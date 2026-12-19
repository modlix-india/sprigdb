//! Reference tables, step 2 (SE2466; SE2565 to SE2568, SE2640): where the
//! copies of a tenant's reference unit R are placed, on four replicated
//! gateways with placement on and the balancer off, so only the test
//! changes placement. The tenant's unit lives on three voters; with
//! `placement.read_copies = 1` its leader lists the fourth node (`spare`)
//! as a learner.
//!
//! - `rp_1_own_placement_puts_r_on_every_tenant_copy` (P1, shards placed
//!   on their own): with the tenant's read copy on `spare`, a 1,000-row
//!   `REFERENCE` table is made; within 30 s of its placement settling, R's
//!   own descriptor (marked `reference`) and its Raft membership (as R's
//!   leader reports it) list a voter or learner on every node holding a
//!   copy of the tenant's unit, `spare` included. With
//!   `placement.read_copies = 0` again, R's learner on `spare` goes from
//!   the descriptor and from the Raft membership within 60 s; SE2566's
//!   20 s grace holds it at least 10 s (a learner kept only by R's own
//!   read-copy count would go at the next 5 s pass).
//! - `rp_2_default_placement_r_follows_the_tenant` (P1, the product's shard
//!   placement): R has no descriptor of its own, and its Raft membership is
//!   the tenant's descriptor's voters and learners, the read copy included.
//! - `rp_3_a_new_learner_seeds_paced_and_serves_once_caught_up` (P2, own
//!   placement): a 1,000-row reference table of about 8 MB is made with no
//!   read copy; with `replication.snapshot_mb_per_second = 1` (DC scope),
//!   `placement.read_copies = 1` gives R a learner on `spare`. Its leader's
//!   log shows R's snapshot sent to `spare` in chunks no faster than M18's
//!   floor (`ms >= bytes / rate * 0.8`, as `engine_repl`'s pacing test);
//!   `spare`'s log shows it restored. Fresh logins on `spare` read the
//!   table all along (1,000 rows, the right sum, every answer); before the
//!   restore none of their reads is served on `spare`'s copy of R
//!   (`sprig_reference_reads_total{served="copy"}` doesn't move there, and
//!   `not_ready` does), after it they are.
//! - `rp_4_a_tenant_voter_without_a_voter_of_r_gets_a_learner_by_the_rule`
//!   (P1, own placement, SE2565 alone): with `placement.read_copies = 0`
//!   (so R's own read-copy count gives it no learner), one of R's voters is
//!   moved off a tenant voter (`node`) onto the spare node, through the
//!   controller's `POST /admin/v1/units/{tenant}:move` with `unit` R. Within
//!   30 s of the move ending, R's descriptor and its Raft membership list
//!   `node` as a learner: more learners than `placement.read_copies`, which
//!   only the reference rule explains. The tenant's descriptor lists no
//!   read copy all along, and `node`'s copy of R answers a read there.
//!
//! ```sh
//! export SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on SPRIGDB_ENGINE_SHARD_LEADERS=spread \
//!   SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on SPRIGDB_ENGINE_SESSIONS_ANYWHERE=on \
//!   SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_INSECURE_CLUSTER=true
//! export SPRIGDB_ENGINE_SHARD_PLACEMENT=own   # rp_1, rp_3, rp_4; unset for rp_2
//! tools/live/stack.sh up 4
//! tools/live/stack.sh tenant live
//! tools/live/stack.sh ctl settings set balancer.mode off --scope dc:dc-a --reason test --yes
//! eval "$(tools/live/stack.sh env live | grep '=' | sed "s/=\(.*\)/='\1'/; s/^/export /")"
//! cargo test -p sprig-gateway --test reference_placement_live -- --ignored --nocapture --exact rp_1_own_placement_puts_r_on_every_tenant_copy
//! ```
//!
//! The test process must see `SPRIGDB_ENGINE_SHARD_PLACEMENT` as the stack
//! does (each test checks it). Each test raises the DC's cluster version to
//! this build first (SE2564, SE2640), works in a database of its own and
//! wants a fresh stack. It reads the gateways' logs in
//! `$SPRIG_LIVE_STATE/gw<n>.log` (JSON lines).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::many_single_char_names,
    missing_docs
)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use serde_json::{Value, json};
use sprig_catalog::units::{self, UnitDescriptor};
use sprig_engine::shards::reference_unit;
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const IGNORE: &str = "live: tools/live/stack.sh up 4 with placement on, balancer off, and a tenant; \
     see the module doc";
const NODES: u64 = 4;
/// P1: from the reference table's placement settling to R listing every
/// tenant copy.
const PLACED_WITHIN: Duration = Duration::from_secs(30);
/// P1: from `placement.read_copies = 0` to R's learner gone.
const REMOVED_WITHIN: Duration = Duration::from_secs(60);
/// SE2566's grace (20 s) less one 5 s pass and a margin.
const GRACE_AT_LEAST: Duration = Duration::from_secs(10);
/// P2: the snapshot rate set for the seed, MB per second.
const RATE_MB: u64 = 1;
const ROWS: u64 = 1_000;

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set ({IGNORE})"))
}

fn base() -> u64 {
    std::env::var("SPRIG_LIVE_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(45_000)
}

/// Whether shards (and so R) are placed on their own here.
fn own_placement() -> bool {
    std::env::var("SPRIGDB_ENGINE_SHARD_PLACEMENT")
        .is_ok_and(|v| v.trim().eq_ignore_ascii_case("own"))
}

struct Env {
    dc: Arc<dyn MetaStore>,
    name: String,
    tenant: u64,
}

async fn env() -> Env {
    let cfg = EtcdConfig::new(vec![var("SPRIG_LIVE_ETCD")]);
    let dc_id = sprig_common::ids::DcId::new(
        std::env::var("SPRIG_LIVE_DC").unwrap_or_else(|_| "dc-a".into()),
    )
    .unwrap();
    let global: Arc<dyn MetaStore> =
        Arc::new(EtcdStore::connect(Tier::Global, &cfg).await.unwrap());
    let dc: Arc<dyn MetaStore> = Arc::new(EtcdStore::connect(Tier::Dc(dc_id), &cfg).await.unwrap());
    let name = var("SPRIG_LIVE_TENANT");
    let tenant = tenant_id(global.as_ref(), &name).await;
    Env { dc, name, tenant }
}

async fn tenant_id(global: &dyn MetaStore, name: &str) -> u64 {
    let prefix = global.tier().key("tenants/").unwrap();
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
        if let Ok(r) = sprig_meta::Record::<sprig_gateway::inherited::DirEntry>::decode(&kv.value)
            && r.body.name == name
        {
            return r.body.tenant_id;
        }
    }
    panic!("no tenant {name} in the directory");
}

impl Env {
    /// SE2564/SE2640: reference tables and R's learners need the DC's
    /// cluster version at this build.
    async fn finalize(&self) {
        let v = env!("CARGO_PKG_VERSION");
        let t0 = Instant::now();
        loop {
            match sprig_catalog::cluster_version::finalize(
                self.dc.as_ref(),
                v,
                "reference_placement_live",
            )
            .await
            {
                Ok(cv) => {
                    println!("rp: cluster version {}", cv.version);
                    return;
                }
                Err(e) => {
                    assert!(t0.elapsed() < Duration::from_secs(60), "finalize {v}: {e}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }

    fn r(&self) -> u64 {
        reference_unit(self.tenant).expect("a reference unit").0
    }

    async fn tenant_desc(&self) -> UnitDescriptor {
        units::read(self.dc.as_ref(), self.tenant)
            .await
            .unwrap()
            .expect("the tenant's descriptor")
    }

    /// R's descriptor of its own, if it has one.
    async fn r_desc(&self) -> Option<UnitDescriptor> {
        units::read_unit(self.dc.as_ref(), self.tenant, self.r())
            .await
            .unwrap()
            .filter(|d| d.unit == self.r())
    }

    /// Sets the tenant's read copies to `n` and waits (60 s) until its
    /// descriptor lists `n` learners; that descriptor.
    async fn read_copies(&self, n: usize) -> UnitDescriptor {
        sprigctl(&[
            "unit",
            "read-copies",
            &self.name,
            &n.to_string(),
            "--reason",
            "reference_placement_live",
        ]);
        let t0 = Instant::now();
        loop {
            let d = self.tenant_desc().await;
            if d.learners.len() == n {
                return d;
            }
            assert!(
                t0.elapsed() < Duration::from_secs(60),
                "the tenant's descriptor never listed {n} read copies: {d:?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

fn opts(n: u64, db: &str) -> OptsBuilder {
    let port = base() + 100 * n + 6;
    OptsBuilder::default()
        .ip_or_hostname("127.0.0.1")
        .tcp_port(u16::try_from(port).unwrap())
        .user(Some(var("SPRIG_LIVE_USER")))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .db_name((!db.is_empty()).then_some(db))
        .prefer_socket(false)
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ))
}

fn code(e: &mysql_async::Error) -> Option<u16> {
    match e {
        mysql_async::Error::Server(s) => Some(s.code),
        _ => None,
    }
}

/// Runs `q` through gateway `n` until it succeeds, retrying the retryable
/// refusals of a cluster settling (39110, 39502, 39424, 1213, 1205) and
/// lost sessions, for up to 120 s.
async fn sql(n: u64, db: &str, q: &str) {
    let t0 = Instant::now();
    let mut c: Option<Conn> = None;
    loop {
        if c.is_none() {
            c = Conn::new(opts(n, db)).await.ok();
        }
        let r = match c.as_mut() {
            Some(conn) => conn.query_drop(q).await,
            None => Err(mysql_async::Error::Other("no connection".into())),
        };
        match r {
            Ok(()) => return,
            Err(e)
                if t0.elapsed() < Duration::from_secs(120)
                    && matches!(code(&e), Some(39110 | 39502 | 39424 | 1213 | 1205) | None) =>
            {
                if code(&e).is_none() {
                    c = None;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(e) => panic!("{}: {e}", &q[..q.len().min(200)]),
        }
    }
}

/// `sprigctl args...` against the stack's controller.
fn sprigctl(args: &[&str]) {
    let cmd = var("SPRIG_LIVE_SPRIGCTL");
    let mut parts = cmd.split_whitespace();
    let bin = parts.next().unwrap();
    let out = std::process::Command::new(bin)
        .args(parts)
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "sprigctl {args:?}: {}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

fn set_setting(key: &str, value: &str, scope: &str) {
    sprigctl(&[
        "settings",
        "set",
        key,
        value,
        "--scope",
        scope,
        "--reason",
        "reference_placement_live",
        "--yes",
    ]);
}

async fn http_text(addr: &str, method: &str, path: &str, body: Option<&Value>) -> String {
    let Ok(mut s) = tokio::net::TcpStream::connect(addr).await else {
        return String::new();
    };
    let b = body.map(Value::to_string).unwrap_or_default();
    let req = format!(
        "{method} {path} HTTP/1.0\r\nHost: {addr}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\n\r\n{b}",
        b.len()
    );
    if s.write_all(req.as_bytes()).await.is_err() {
        return String::new();
    }
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out).await;
    String::from_utf8_lossy(&out).into_owned()
}

/// The JSON body of an Admin API answer from gateway `n` (chunked or not).
async fn admin(n: u64, method: &str, path: &str, body: Option<&Value>) -> Value {
    let addr = format!("127.0.0.1:{}", base() + 100 * n + 1);
    let text = http_text(&addr, method, path, body).await;
    let Some((head, body)) = text.split_once("\r\n\r\n") else {
        return Value::Null;
    };
    let body = if head.to_ascii_lowercase().contains("chunked") {
        match (body.find('{'), body.rfind('}')) {
            (Some(a), Some(b)) if a <= b => &body[a..=b],
            _ => return Value::Null,
        }
    } else {
        body
    };
    serde_json::from_str(body).unwrap_or(Value::Null)
}

/// `metric` on gateway `n`, summed over the label sets containing `label`
/// (all of them for an empty `label`); 0 when it isn't recorded.
async fn metric(n: u64, metric: &str, label: &str) -> f64 {
    let addr = format!("127.0.0.1:{}", base() + 90 + n);
    let text = http_text(&addr, "GET", "/metrics", None).await;
    let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    let mut sum = 0.0;
    for l in body.lines() {
        let Some((name, v)) = l.rsplit_once(' ') else {
            continue;
        };
        let ours = name == metric || name.starts_with(&format!("{metric}{{"));
        if ours && name.contains(label) {
            sum += v.parse::<f64>().unwrap_or(0.0);
        }
    }
    sum
}

/// One unit as gateway `n`'s `/admin/v1/engine/units` reports it.
#[derive(Debug, Clone, Default)]
struct UnitSeen {
    voters: BTreeSet<u64>,
    learners: BTreeSet<u64>,
    leading: bool,
    applied: u64,
    committed: u64,
}

async fn units_on(n: u64) -> BTreeMap<u64, UnitSeen> {
    let v = admin(n, "GET", "/admin/v1/engine/units", None).await;
    let set = |x: &Value| -> BTreeSet<u64> {
        x.as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_u64)
            .collect()
    };
    v["units"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|u| {
            Some((
                u["unit"].as_u64()?,
                UnitSeen {
                    voters: set(&u["voters"]),
                    learners: set(&u["learners"]),
                    leading: u["leading"].as_bool() == Some(true),
                    applied: u["applied"].as_u64().unwrap_or(0),
                    committed: u["committed"].as_u64().unwrap_or(0),
                },
            ))
        })
        .collect()
}

/// Unit `u`'s Raft membership as its leader reports it, and the leader.
async fn membership(u: u64) -> Option<(u64, UnitSeen)> {
    for n in 1..=NODES {
        if let Some(s) = units_on(n).await.remove(&u)
            && s.leading
        {
            return Some((n, s));
        }
    }
    None
}

/// The tables' maps on gateway `n` (`shards:list`): object -> its entry.
async fn maps(n: u64, tenant: u64) -> BTreeMap<u64, Value> {
    let v = admin(
        n,
        "POST",
        "/admin/v1/engine/shards:list",
        Some(&json!({"tenant": tenant})),
    )
    .await;
    v["objects"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|m| Some((m["object"].as_u64()?, m.clone())))
        .collect()
}

/// Waits (60 s) until gateway 1 lists a reference table newer than
/// `after`, then until the map of it on each gateway of `nodes` (those
/// holding a copy of the tenant's unit: another node knows no map of the
/// tenant's) is the reference unit; the object.
async fn await_reference(tenant: u64, after: u64, nodes: &BTreeSet<u64>) -> u64 {
    let t0 = Instant::now();
    let object = loop {
        let m = maps(1, tenant).await;
        if let Some(o) = m
            .iter()
            .filter(|(o, e)| **o > after && e["reference"] == true)
            .map(|(o, _)| *o)
            .max()
        {
            break o;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "no reference table newer than {after}: {m:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    loop {
        let mut short = Vec::new();
        for n in nodes {
            let m = maps(*n, tenant).await;
            if !m.get(&object).is_some_and(|e| e["reference"] == true) {
                short.push(*n);
            }
        }
        if short.is_empty() {
            return object;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "object {object}'s maps aren't the reference unit on gateways {short:?} (of {nodes:?})"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn last_object(tenant: u64) -> u64 {
    maps(1, tenant).await.keys().max().copied().unwrap_or(0)
}

/// Gateway logs read from where the last read stopped.
struct Logs {
    at: BTreeMap<u64, u64>,
}

impl Logs {
    fn path(n: u64) -> std::path::PathBuf {
        std::path::Path::new(&var("SPRIG_LIVE_STATE")).join(format!("gw{n}.log"))
    }

    /// From now on.
    fn now() -> Self {
        let at = (1..=NODES)
            .map(|n| (n, std::fs::metadata(Self::path(n)).map_or(0, |m| m.len())))
            .collect();
        Self { at }
    }

    /// Gateway `n`'s JSON log lines written since the last call.
    fn new_lines(&mut self, n: u64) -> Vec<Value> {
        use std::io::{Read, Seek, SeekFrom};
        let from = self.at.get(&n).copied().unwrap_or(0);
        let Ok(mut f) = std::fs::File::open(Self::path(n)) else {
            return Vec::new();
        };
        if f.seek(SeekFrom::Start(from)).is_err() {
            return Vec::new();
        }
        let mut buf = Vec::new();
        let _ = f.read_to_end(&mut buf);
        // Only whole lines; a partial last line is read next time.
        let end = buf.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
        self.at.insert(n, from + end as u64);
        String::from_utf8_lossy(&buf[..end])
            .lines()
            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            .collect()
    }
}

fn message(v: &Value) -> &str {
    v["message"]
        .as_str()
        .or_else(|| v["fields"]["message"].as_str())
        .unwrap_or("")
}

fn field(v: &Value, k: &str) -> Option<u64> {
    v.get(k)
        .or_else(|| v["fields"].get(k))
        .and_then(|x| x.as_u64().or_else(|| x.as_str()?.parse().ok()))
}

fn flag(v: &Value, k: &str) -> Option<bool> {
    v.get(k)
        .or_else(|| v["fields"].get(k))
        .and_then(Value::as_bool)
}

/// The spare node: the one outside the tenant's voters.
fn spare_of(d: &UnitDescriptor) -> u64 {
    (1..=NODES)
        .find(|n| !d.voters.contains(n))
        .expect("a node outside the tenant's voters")
}

/// Every node holding a copy of the tenant's unit (voters and read
/// copies).
fn holders(d: &UnitDescriptor) -> BTreeSet<u64> {
    units::tenant_holders(d).into_iter().collect()
}

fn listed(d: &UnitDescriptor) -> BTreeSet<u64> {
    d.voters.iter().chain(&d.learners).copied().collect()
}

/// A tiny xorshift, for row padding that doesn't compress to nothing.
fn pad(seed: u64, len: usize) -> String {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut s = String::with_capacity(len);
    while s.len() < len {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let _ = write!(s, "{x:016x}");
    }
    s.truncate(len);
    s
}

/// Makes `db.ref`, a reference table of [`ROWS`] rows (`pad_len` padding
/// characters each), through gateway 1; its object id once every gateway
/// maps it to R.
async fn make_reference_table(env: &Env, db: &str, pad_len: usize) -> u64 {
    sql(1, "", &format!("DROP DATABASE IF EXISTS {db}")).await;
    sql(1, "", &format!("CREATE DATABASE {db}")).await;
    let start = last_object(env.tenant).await;
    let col = if pad_len > 0 {
        format!(", pad VARCHAR({pad_len})")
    } else {
        String::new()
    };
    sql(
        1,
        db,
        &format!("CREATE TABLE ref (id INT PRIMARY KEY, v INT{col}) REFERENCE"),
    )
    .await;
    let per = if pad_len > 0 { 50 } else { 250 };
    for chunk in 0..ROWS / per {
        let vals: Vec<String> = (0..per)
            .map(|i| {
                let id = chunk * per + i;
                if pad_len > 0 {
                    format!("({id}, {id}, '{}')", pad(id + 1, pad_len))
                } else {
                    format!("({id}, {id})")
                }
            })
            .collect();
        sql(1, db, &format!("INSERT INTO ref VALUES {}", vals.join(","))).await;
    }
    let nodes = holders(&env.tenant_desc().await);
    await_reference(env.tenant, start, &nodes).await
}

/// The sum of `v` over the rows (0 to 999).
const SUM: u64 = ROWS * (ROWS - 1) / 2;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: tools/live/stack.sh up 4, placement on, shards placed on their own, balancer off, a tenant"]
async fn rp_1_own_placement_puts_r_on_every_tenant_copy() {
    assert!(
        own_placement(),
        "rp_1 needs SPRIGDB_ENGINE_SHARD_PLACEMENT=own (stack and test)"
    );
    let env = env().await;
    env.finalize().await;
    let r = env.r();
    let d = env.read_copies(0).await;
    let spare = spare_of(&d);
    println!(
        "rp1: tenant {} voters {:?}; R is unit {r}; the read copy goes on node {spare}",
        env.tenant, d.voters
    );
    // The tenant's read copy on the spare node.
    let t0 = Instant::now();
    let d = env.read_copies(1).await;
    assert_eq!(d.learners, vec![spare], "{d:?}");
    println!(
        "rp1: tenant lists node {spare} as a read copy after {:?}",
        t0.elapsed()
    );

    // A 1,000-row reference table; then R lists every tenant copy.
    let object = make_reference_table(&env, "rp_1_db", 0).await;
    let settled = Instant::now();
    println!("rp1: reference table is object {object}, placed in R on every gateway");
    let mut desc_ok: Option<Duration> = None;
    let mut raft_ok: Option<Duration> = None;
    let mut last = String::new();
    while settled.elapsed() < PLACED_WITHIN + Duration::from_secs(5) {
        let td = env.tenant_desc().await;
        let want = holders(&td);
        let rd = env.r_desc().await;
        if desc_ok.is_none()
            && let Some(rd) = &rd
            && rd.reference
            && want.is_subset(&listed(rd))
        {
            desc_ok = Some(settled.elapsed());
            println!(
                "rp1: R's descriptor lists {:?} voters, {:?} learners (tenant copies {want:?}) after {:?}",
                rd.voters,
                rd.learners,
                settled.elapsed()
            );
        }
        let m = membership(r).await;
        if raft_ok.is_none()
            && let Some((leader, s)) = &m
            && want.is_subset(&s.voters.union(&s.learners).copied().collect())
        {
            raft_ok = Some(settled.elapsed());
            println!(
                "rp1: R's Raft membership (leader node {leader}) voters {:?} learners {:?} after {:?}",
                s.voters,
                s.learners,
                settled.elapsed()
            );
        }
        last = format!("tenant {td:?}; R {rd:?}; R's group {m:?}");
        if desc_ok.is_some() && raft_ok.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let desc_ok =
        desc_ok.unwrap_or_else(|| panic!("R's descriptor never listed every tenant copy: {last}"));
    let raft_ok = raft_ok
        .unwrap_or_else(|| panic!("R's Raft membership never held every tenant copy: {last}"));
    let rd = env.r_desc().await.expect("R's own descriptor");
    assert!(rd.reference && rd.with_tenant, "R's marker: {rd:?}");
    let spare_learner = !rd.voters.contains(&spare);
    println!(
        "rp1: R voters {:?}, learners {:?}: node {spare} holds a {}",
        rd.voters,
        rd.learners,
        if spare_learner { "learner" } else { "voter" }
    );
    // What the rule logged on R's leader (printed only: it logs on a
    // rewrite, whichever pass made it).
    let mut logs = Logs {
        at: BTreeMap::new(),
    };
    for n in 1..=NODES {
        for l in logs.new_lines(n) {
            if message(&l).starts_with("reference unit: a learner") && field(&l, "unit") == Some(r)
            {
                println!("rp1: gw{n} log: {l}");
            }
        }
    }

    // The tenant's read copy goes: R's learner there goes too.
    let mut logs = Logs::now();
    let t_off = Instant::now();
    let d = env.read_copies(0).await;
    println!(
        "rp1: tenant lists no read copy {:?} after read_copies = 0 ({d:?})",
        t_off.elapsed()
    );
    let mut desc_gone: Option<Duration> = None;
    let mut raft_gone: Option<Duration> = None;
    let mut replica_gone: Option<Duration> = None;
    let mut last = String::new();
    while t_off.elapsed() < REMOVED_WITHIN + Duration::from_secs(10) {
        let rd = env.r_desc().await;
        if desc_gone.is_none() && rd.as_ref().is_some_and(|d| !d.learners.contains(&spare)) {
            desc_gone = Some(t_off.elapsed());
            println!(
                "rp1: R's descriptor dropped node {spare} after {:?}",
                t_off.elapsed()
            );
        }
        let m = membership(r).await;
        if raft_gone.is_none()
            && m.as_ref()
                .is_some_and(|(_, s)| !s.learners.contains(&spare))
        {
            raft_gone = Some(t_off.elapsed());
            println!(
                "rp1: R's Raft membership dropped node {spare} after {:?}",
                t_off.elapsed()
            );
        }
        if replica_gone.is_none() && !units_on(spare).await.contains_key(&r) {
            replica_gone = Some(t_off.elapsed());
            println!(
                "rp1: node {spare} holds no replica of R after {:?}",
                t_off.elapsed()
            );
        }
        last = format!("R {rd:?}; R's group {m:?}");
        if desc_gone.is_some() && raft_gone.is_some() && replica_gone.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    for n in 1..=NODES {
        for l in logs.new_lines(n) {
            let msg = message(&l);
            if (msg.starts_with("reference unit: a learner") && field(&l, "unit") == Some(r))
                || (msg.starts_with("read copies: changing the unit's learners")
                    && field(&l, "unit") == Some(r))
            {
                println!("rp1: gw{n} log: {l}");
            }
        }
    }
    println!(
        "rp1: RESULT placed: descriptor {desc_ok:?}, raft {raft_ok:?} (bound {PLACED_WITHIN:?}); \
         removed: descriptor {desc_gone:?}, raft {raft_gone:?}, replica {replica_gone:?} (bound {REMOVED_WITHIN:?})"
    );
    assert!(
        desc_ok <= PLACED_WITHIN,
        "R's descriptor listed every tenant copy only after {desc_ok:?}"
    );
    assert!(
        raft_ok <= PLACED_WITHIN,
        "R's Raft membership held every tenant copy only after {raft_ok:?}"
    );
    let desc_gone =
        desc_gone.unwrap_or_else(|| panic!("R kept its learner on node {spare}: {last}"));
    let raft_gone = raft_gone.unwrap_or_else(|| panic!("R's group kept node {spare}: {last}"));
    assert!(
        desc_gone <= REMOVED_WITHIN,
        "R's descriptor dropped node {spare} only after {desc_gone:?}"
    );
    assert!(
        raft_gone <= REMOVED_WITHIN,
        "R's group dropped node {spare} only after {raft_gone:?}"
    );
    if spare_learner {
        assert!(
            desc_gone >= GRACE_AT_LEAST,
            "R's learner on node {spare} went after {desc_gone:?}: SE2566's 20 s grace didn't hold it \
             (a learner kept by R's read-copy count alone goes at the next pass)"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: tools/live/stack.sh up 4, placement on, default shard placement, balancer off, a tenant"]
async fn rp_2_default_placement_r_follows_the_tenant() {
    assert!(
        !own_placement(),
        "rp_2 needs the default shard placement (SPRIGDB_ENGINE_SHARD_PLACEMENT unset)"
    );
    let env = env().await;
    env.finalize().await;
    let r = env.r();
    let d = env.read_copies(0).await;
    let spare = spare_of(&d);
    let d = env.read_copies(1).await;
    assert_eq!(d.learners, vec![spare], "{d:?}");
    make_reference_table(&env, "rp_2_db", 0).await;
    let settled = Instant::now();
    // One check: no descriptor of its own, and its group is the tenant's
    // descriptor's voters and learners.
    let mut last = String::new();
    let mut ok: Option<Duration> = None;
    while settled.elapsed() < PLACED_WITHIN {
        let td = env.tenant_desc().await;
        let own = env.r_desc().await;
        let m = membership(r).await;
        let voters: BTreeSet<u64> = td.voters.iter().copied().collect();
        let learners: BTreeSet<u64> = td.learners.iter().copied().collect();
        if own.is_none()
            && let Some((_, s)) = &m
            && s.voters == voters
            && s.learners == learners
        {
            ok = Some(settled.elapsed());
            println!(
                "rp2: R (unit {r}) has no descriptor of its own; its group: voters {:?} learners {:?} = the tenant's, after {:?}",
                s.voters,
                s.learners,
                settled.elapsed()
            );
            break;
        }
        last = format!("tenant {td:?}; R's own descriptor {own:?}; R's group {m:?}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    env.read_copies(0).await;
    println!("rp2: RESULT followed after {ok:?} (bound {PLACED_WITHIN:?})");
    assert!(
        ok.is_some(),
        "R doesn't follow the tenant's descriptor: {last}"
    );
}

/// One sample of the reads on the spare node while R's learner seeds.
#[derive(Debug)]
struct Sample {
    at: Duration,
    answer: Result<(u64, u64), String>,
    copy: f64,
    not_ready: f64,
    restored: bool,
}

/// A fresh login on gateway `n` (where its session runs is decided at
/// login) and the table's count and sum.
async fn count_on(n: u64, db: &str) -> Result<(u64, u64), String> {
    let mut c = Conn::new(opts(n, db)).await.map_err(|e| e.to_string())?;
    let r: Option<(u64, u64)> = c
        .query_first("SELECT COUNT(*), CAST(COALESCE(SUM(v), 0) AS UNSIGNED) FROM ref")
        .await
        .map_err(|e| e.to_string())?;
    let _ = c.disconnect().await;
    r.ok_or_else(|| "no row".to_owned())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: tools/live/stack.sh up 4, placement on, shards placed on their own, balancer off, a tenant"]
async fn rp_3_a_new_learner_seeds_paced_and_serves_once_caught_up() {
    assert!(
        own_placement(),
        "rp_3 needs SPRIGDB_ENGINE_SHARD_PLACEMENT=own (stack and test)"
    );
    let env = env().await;
    env.finalize().await;
    let r = env.r();
    let db = "rp_3_db";
    let d = env.read_copies(0).await;
    let spare = spare_of(&d);
    // About 8 MB of rows (8,000 hex characters each).
    make_reference_table(&env, db, 8_000).await;
    let t0 = Instant::now();
    let rd = loop {
        if let Some(rd) = env.r_desc().await {
            break rd;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "R has no descriptor of its own"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    assert!(
        !listed(&rd).contains(&spare),
        "R already has a copy on node {spare}: {rd:?}"
    );
    let (leader, s) = membership(r).await.expect("R's leader");
    let log = units_on(leader).await.remove(&r);
    let raw = admin(leader, "GET", "/admin/v1/engine/units", None).await;
    let rlog = raw["units"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|u| u["unit"].as_u64() == Some(r))
        .map(|u| u["log"].clone());
    println!(
        "rp3: R (unit {r}) led on node {leader}: voters {:?}; committed {:?}; log {rlog:?}; learner to come on node {spare}",
        s.voters,
        log.map(|l| l.committed)
    );
    // The seed's pace.
    set_setting(
        "replication.snapshot_mb_per_second",
        &RATE_MB.to_string(),
        "dc:dc-a",
    );
    tokio::time::sleep(Duration::from_secs(12)).await;
    // Reads on the spare node before: right, and not on a copy there.
    assert_eq!(count_on(spare, db).await, Ok((ROWS, SUM)));
    let copy0 = metric(spare, "sprig_reference_reads_total", "served=\"copy\"").await;
    let not_ready0 = metric(spare, "sprig_reference_reads_total", "served=\"not_ready\"").await;
    let mut logs = Logs::now();

    let t_on = Instant::now();
    sprigctl(&[
        "unit",
        "read-copies",
        &env.name,
        "1",
        "--reason",
        "reference_placement_live rp_3",
    ]);
    let mut samples: Vec<Sample> = Vec::new();
    let mut listed_at: Option<Duration> = None;
    let mut sent: Option<(u64, Value)> = None;
    let mut restored: Option<(Duration, Value)> = None;
    let mut caught_up_at: Option<Duration> = None;
    let mut served_at: Option<Duration> = None;
    while t_on.elapsed() < Duration::from_secs(150) {
        let at = t_on.elapsed();
        let answer = count_on(spare, db).await;
        let copy = metric(spare, "sprig_reference_reads_total", "served=\"copy\"").await - copy0;
        let not_ready =
            metric(spare, "sprig_reference_reads_total", "served=\"not_ready\"").await - not_ready0;
        // The logs after the metrics: a restore seen here came after them
        // or with them.
        for n in 1..=NODES {
            for l in logs.new_lines(n) {
                let msg = message(&l);
                if msg == "raft: snapshot sent in chunks"
                    && field(&l, "group") == Some(r)
                    && field(&l, "to") == Some(spare)
                {
                    println!("rp3: gw{n} log: {l}");
                    if flag(&l, "complete") != Some(false) {
                        sent = Some((n, l));
                    }
                } else if n == spare
                    && msg.starts_with("raft: snapshot restored from its file")
                    && field(&l, "group") == Some(r)
                {
                    println!("rp3: gw{n} log ({at:?}): {l}");
                    if flag(&l, "ok") != Some(false) && restored.is_none() {
                        restored = Some((at, l));
                    }
                }
            }
        }
        if listed_at.is_none()
            && env
                .r_desc()
                .await
                .is_some_and(|d| d.learners.contains(&spare))
        {
            listed_at = Some(at);
            println!("rp3: R's descriptor lists node {spare} after {at:?}");
        }
        if caught_up_at.is_none()
            && let Some(u) = units_on(spare).await.get(&r)
            && u.applied > 0
            && u.committed.saturating_sub(u.applied) <= 16
        {
            caught_up_at = Some(at);
            println!(
                "rp3: node {spare}'s replica of R applied {} of {} after {at:?}",
                u.applied, u.committed
            );
        }
        if served_at.is_none() && copy > 0.0 {
            served_at = Some(at);
            println!("rp3: node {spare} served a read of R on its copy after {at:?}");
        }
        samples.push(Sample {
            at,
            answer,
            copy,
            not_ready,
            restored: restored.is_some(),
        });
        if let (Some((r_at, _)), Some(s_at)) = (&restored, served_at)
            && at > *r_at + Duration::from_secs(3)
            && at > s_at + Duration::from_secs(3)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Back as it was.
    env.read_copies(0).await;
    set_setting("replication.snapshot_mb_per_second", "160", "dc:dc-a");

    let wrong: Vec<&Sample> = samples
        .iter()
        .filter(|s| matches!(s.answer, Ok(a) if a != (ROWS, SUM)))
        .collect();
    let failed: Vec<&Sample> = samples.iter().filter(|s| s.answer.is_err()).collect();
    // Copy reads before the restore line: those counted in a sample taken
    // before the restore was seen, but for the last such sample (the
    // replica can serve a moment before the line is written).
    let before: Vec<&Sample> = samples.iter().filter(|s| !s.restored).collect();
    let early = before
        .iter()
        .rev()
        .skip(1)
        .find(|s| s.copy > 0.0)
        .map(|s| (s.at, s.copy));
    let not_ready_before = before.last().map_or(0.0, |s| s.not_ready);
    let copy_after = samples.last().map_or(0.0, |s| s.copy);
    println!(
        "rp3: {} reads on node {spare}: {} wrong, {} failed; before the restore: {} samples, not_ready {not_ready_before}, \
         copy {:?}; after: copy {copy_after}",
        samples.len(),
        wrong.len(),
        failed.len(),
        before.len(),
        before.last().map(|s| s.copy)
    );
    for s in failed.iter().take(10) {
        println!("rp3:   failed {:?}: {:?}", s.at, s.answer);
    }
    let (from, line) = sent.unwrap_or_else(|| {
        panic!("no log line of R's snapshot (unit {r}) sent in chunks to node {spare}: the learner caught up from the log, or its seed never finished")
    });
    let bytes = field(&line, "bytes").unwrap_or(0);
    let ms = field(&line, "ms").unwrap_or(0);
    let rate = RATE_MB << 20;
    let mbps = bytes as f64 / f64::from(1u32 << 20) / (ms.max(1) as f64 / 1000.0);
    let floor_ms = (bytes as f64 / rate as f64 * 0.8 * 1000.0) as u64;
    println!(
        "rp3: RESULT listed {listed_at:?}; seed {bytes} bytes from node {from} in {ms} ms = {mbps:.2} MB/s \
         (setting {RATE_MB} MB/s; M18 floor {floor_ms} ms); restored {:?}; caught up {caught_up_at:?}; \
         first copy read {served_at:?}; not_ready before {not_ready_before}",
        restored.as_ref().map(|(a, _)| *a)
    );
    assert!(
        listed_at.is_some_and(|a| a <= PLACED_WITHIN),
        "R's descriptor listed node {spare} after {listed_at:?}"
    );
    assert!(
        bytes >= 1 << 20,
        "R's snapshot is {bytes} bytes: too small to show its pace"
    );
    assert!(
        ms >= floor_ms,
        "not paced: {bytes} bytes in {ms} ms at {RATE_MB} MB/s"
    );
    let (restored_at, rline) =
        restored.unwrap_or_else(|| panic!("node {spare}'s log shows no restore of R"));
    println!(
        "rp3: node {spare} restored R ({:?} bytes) after {restored_at:?}",
        field(&rline, "bytes")
    );
    assert!(wrong.is_empty(), "wrong answers on node {spare}: {wrong:?}");
    assert!(
        early.is_none(),
        "node {spare} served a read of R on its copy before the copy was restored: {early:?}"
    );
    assert!(
        not_ready_before >= 1.0,
        "no read on node {spare} was kept off its copy of R while it seeded (not_ready {not_ready_before})"
    );
    assert!(
        copy_after >= 1.0,
        "node {spare} never served a read of R on its copy"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: tools/live/stack.sh up 4, placement on, shards placed on their own, balancer off, a tenant"]
async fn rp_4_a_tenant_voter_without_a_voter_of_r_gets_a_learner_by_the_rule() {
    assert!(
        own_placement(),
        "rp_4 needs SPRIGDB_ENGINE_SHARD_PLACEMENT=own (stack and test)"
    );
    let env = env().await;
    env.finalize().await;
    let r = env.r();
    let db = "rp_4_db";
    let d = env.read_copies(0).await;
    let spare = spare_of(&d);
    make_reference_table(&env, db, 0).await;
    // R as made: the tenant's voters, no learner (no read copies, and every
    // tenant copy holds a voter of R).
    let t0 = Instant::now();
    let rd = loop {
        if let Some(rd) = env.r_desc().await
            && rd.learners.is_empty()
            && rd.moving.is_none()
        {
            break rd;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "R has no settled descriptor of its own: {:?}",
            env.r_desc().await
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    assert_eq!(
        rd.voters.iter().copied().collect::<BTreeSet<u64>>(),
        d.voters.iter().copied().collect::<BTreeSet<u64>>(),
        "R's voters aren't the tenant's: {rd:?}"
    );
    // Move a voter of R that doesn't lead it (nor is its home) off a
    // tenant voter onto the spare node.
    let (leader, _) = membership(r).await.expect("R's leader");
    let node = d
        .voters
        .iter()
        .copied()
        .find(|n| *n != leader && *n != rd.home)
        .expect("a tenant voter neither leading R nor its home");
    println!(
        "rp4: tenant {} voters {:?}, no read copy; R (unit {r}) voters {:?}, leader {leader}, home {}; \
         moving R's voter on node {node} to node {spare}",
        env.tenant, d.voters, rd.voters, rd.home
    );
    let ctl = format!("127.0.0.1:{}", base() + 80);
    let path = format!("/admin/v1/units/{}:move", env.tenant);
    let body =
        json!({"from": node, "to": spare, "unit": r, "reason": "reference_placement_live rp_4"});
    let answer = http_text(&ctl, "POST", &path, Some(&body)).await;
    let status = answer.split_whitespace().nth(1).unwrap_or("");
    assert_eq!(status, "200", "POST {path} {body}: {answer}");
    let t_move = Instant::now();
    let moved = loop {
        let rd = env.r_desc().await.expect("R's descriptor");
        if rd.moving.is_none() && rd.voters.contains(&spare) && !rd.voters.contains(&node) {
            break t_move.elapsed();
        }
        assert!(
            t_move.elapsed() < Duration::from_secs(180),
            "R's move from node {node} to node {spare} didn't end: {rd:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let t_end = Instant::now();
    println!("rp4: R's move ended after {moved:?}");
    // Now node `node` holds a tenant voter and no voter of R: only the rule
    // gives it a learner of R.
    let mut desc_ok: Option<Duration> = None;
    let mut raft_ok: Option<Duration> = None;
    let mut ready: Option<Duration> = None;
    let mut tenant_learners: BTreeSet<u64> = BTreeSet::new();
    let mut last = String::new();
    while t_end.elapsed() < PLACED_WITHIN + Duration::from_secs(10) {
        let td = env.tenant_desc().await;
        tenant_learners.extend(td.learners.iter().copied());
        let rd = env.r_desc().await;
        if desc_ok.is_none()
            && let Some(rd) = &rd
            && rd.learners == vec![node]
        {
            desc_ok = Some(t_end.elapsed());
            println!(
                "rp4: R's descriptor: voters {:?}, learners {:?} (read_copies 0) after {:?}",
                rd.voters,
                rd.learners,
                t_end.elapsed()
            );
        }
        let m = membership(r).await;
        if raft_ok.is_none()
            && let Some((l, s)) = &m
            && s.learners.contains(&node)
            && !s.voters.contains(&node)
        {
            raft_ok = Some(t_end.elapsed());
            println!(
                "rp4: R's Raft membership (leader node {l}): voters {:?} learners {:?} after {:?}",
                s.voters,
                s.learners,
                t_end.elapsed()
            );
        }
        if ready.is_none()
            && let Some(u) = units_on(node).await.get(&r)
            && u.applied > 0
            && u.committed.saturating_sub(u.applied) <= 16
        {
            ready = Some(t_end.elapsed());
            println!(
                "rp4: node {node}'s learner of R applied {} of {} after {:?}",
                u.applied,
                u.committed,
                t_end.elapsed()
            );
        }
        last = format!("tenant {td:?}; R {rd:?}; R's group {m:?}");
        if desc_ok.is_some() && raft_ok.is_some() && ready.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // The learner on `node` serves a read there.
    let copy0 = metric(node, "sprig_reference_reads_total", "served=\"copy\"").await;
    let answer = count_on(node, db).await;
    let copy1 = metric(node, "sprig_reference_reads_total", "served=\"copy\"").await;
    println!("rp4: a read on node {node}: {answer:?}, copy reads there {copy0} -> {copy1}");
    println!(
        "rp4: RESULT move {moved:?}; learner on node {node}: descriptor {desc_ok:?}, raft {raft_ok:?}, \
         caught up {ready:?} (bound {PLACED_WITHIN:?}); tenant read copies seen {tenant_learners:?}"
    );
    assert!(
        tenant_learners.is_empty(),
        "the tenant had read copies {tenant_learners:?}: they could explain R's learner"
    );
    let desc_ok = desc_ok.unwrap_or_else(|| {
        panic!("R's descriptor never listed node {node} as its one learner (read_copies 0): {last}")
    });
    let raft_ok = raft_ok
        .unwrap_or_else(|| panic!("R's Raft group never took node {node} as a learner: {last}"));
    assert!(desc_ok <= PLACED_WITHIN, "listed only after {desc_ok:?}");
    assert!(
        raft_ok <= PLACED_WITHIN,
        "in R's group only after {raft_ok:?}"
    );
    assert_eq!(answer, Ok((ROWS, SUM)), "a read on node {node}");
}
