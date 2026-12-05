//! Redis sessions follow their tenant's leader (SE1537), live: when the
//! unit's leadership moves, an idle session goes on on the new leader with
//! the same identity (its principal and row-level security) and what the
//! client set up, on the same client connection: no reconnect.
//!
//! Two connections through a gateway that doesn't lead the tenant (handed
//! to the leader at their login) and two straight to the leader: before and
//! after `sprigctl unit home` moves the leadership, the same commands get
//! the same answers: own keys read, other users' keys hidden (nil), a write
//! outside the user's keys refused by row-level security (39363), a command
//! row-level security can't guard refused (39366), a read-only user's write
//! refused by privileges, `CLIENT GETNAME` kept.
//!
//! Needs the local stack of `tools/live/stack.sh` with three gateways and
//! placement on, and a tenant made by `stack.sh tenant`:
//!
//! ```sh
//! SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed "s/=\(.*\)/='\1'/; s/^/export /")"
//! cargo test -p sprig-gateway --test redis_move_live -- --ignored --nocapture
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stderr,
    missing_docs
)]

use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const PW: &str = "Redis-move-pw-1";

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set: see the module's doc"))
}

/// A Redis reply, as far as this test needs.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Reply {
    Ok(String),
    Err(String),
    Int(i64),
    Bulk(Option<Vec<u8>>),
    Array(Vec<Reply>),
}

/// One raw RESP2 connection, so a reconnect can't hide: the test fails if
/// the server closes it.
struct Raw {
    s: TcpStream,
    buf: Vec<u8>,
}

impl Raw {
    async fn connect(addr: &str, user: &str, pw: &str, name: &str) -> Self {
        let s = TcpStream::connect(addr).await.unwrap();
        let mut r = Self { s, buf: Vec::new() };
        let user = format!("{}.{user}", var("SPRIG_LIVE_TENANT"));
        let a = r.cmd(&["AUTH", &user, pw]).await;
        assert_eq!(a, Reply::Ok("OK".into()), "AUTH as {user} at {addr}");
        let n = r.cmd(&["CLIENT", "SETNAME", name]).await;
        assert_eq!(n, Reply::Ok("OK".into()), "CLIENT SETNAME");
        r
    }

    async fn cmd(&mut self, args: &[&str]) -> Reply {
        let mut out = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            out.extend_from_slice(format!("${}\r\n{a}\r\n", a.len()).as_bytes());
        }
        self.s.write_all(&out).await.unwrap();
        tokio::time::timeout(Duration::from_secs(20), self.reply())
            .await
            .expect("a reply within 20 s")
    }

    async fn line(&mut self) -> String {
        loop {
            if let Some(i) = self.buf.windows(2).position(|w| w == b"\r\n") {
                let l = String::from_utf8_lossy(&self.buf[..i]).into_owned();
                self.buf.drain(..i + 2);
                return l;
            }
            self.fill().await;
        }
    }

    async fn fill(&mut self) {
        let mut b = [0u8; 4096];
        let n = self.s.read(&mut b).await.unwrap();
        assert!(
            n > 0,
            "the server closed the connection (a reconnect would be needed)"
        );
        self.buf.extend_from_slice(&b[..n]);
    }

    fn reply(&mut self) -> std::pin::Pin<Box<dyn std::future::Future<Output = Reply> + Send + '_>> {
        Box::pin(async move {
            let l = self.line().await;
            let (t, rest) = l.split_at(1);
            match t {
                "+" => Reply::Ok(rest.to_owned()),
                "-" => Reply::Err(rest.to_owned()),
                ":" => Reply::Int(rest.parse().unwrap()),
                "$" => {
                    let n: i64 = rest.parse().unwrap();
                    if n < 0 {
                        return Reply::Bulk(None);
                    }
                    let n = usize::try_from(n).unwrap();
                    while self.buf.len() < n + 2 {
                        self.fill().await;
                    }
                    let v = self.buf[..n].to_vec();
                    self.buf.drain(..n + 2);
                    Reply::Bulk(Some(v))
                }
                "*" => {
                    let n: i64 = rest.parse().unwrap();
                    let mut v = Vec::new();
                    for _ in 0..n.max(0) {
                        v.push(self.reply().await);
                    }
                    Reply::Array(v)
                }
                other => panic!("unexpected reply type {other}: {l}"),
            }
        })
    }
}

/// What a session's checks answered, compared before and after the move.
#[derive(Debug, PartialEq, Eq)]
struct Seen {
    name: Reply,
    own: Reply,
    hidden: Reply,
    rls_write: String,
    unguarded: String,
    ro_write: String,
    ro_read: Reply,
}

fn err_class(r: &Reply) -> String {
    match r {
        Reply::Err(e) if e.contains("39363") => "39363".into(),
        Reply::Err(e) if e.contains("39366") => "39366".into(),
        Reply::Err(e) if e.contains("1142") || e.to_ascii_lowercase().contains("denied") => {
            "1142".into()
        }
        other => format!("{other:?}"),
    }
}

async fn checks(alice: &mut Raw, ro: &mut Raw, name: &str) -> Seen {
    let s = Seen {
        name: alice.cmd(&["CLIENT", "GETNAME"]).await,
        own: alice.cmd(&["GET", "mvt_alice:k1"]).await,
        hidden: alice.cmd(&["GET", "mvt_bob:k1"]).await,
        rls_write: err_class(&alice.cmd(&["SET", "mvt_bob:x", "1"]).await),
        unguarded: err_class(&alice.cmd(&["RANDOMKEY"]).await),
        ro_write: err_class(&ro.cmd(&["SET", "mvt_ro:x", "1"]).await),
        ro_read: ro.cmd(&["GET", "mvt_alice:k1"]).await,
    };
    eprintln!("{name}: {s:?}");
    s
}

fn sprigctl(args: &[&str]) -> String {
    let base = var("SPRIG_LIVE_SPRIGCTL");
    let mut it = base.split_whitespace();
    let out = std::process::Command::new(it.next().unwrap())
        .args(it)
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "sprigctl {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

/// Makes node `n` the unit's leader and waits until node `n`'s gateway says
/// it leads the tenant's unit.
async fn lead_on(tenant: &str, n: u64) {
    sprigctl(&["unit", "home", tenant, &n.to_string()]);
    let http = var(&format!("SPRIG_LIVE_GW{n}_HTTP"));
    let base = var("SPRIG_LIVE_SPRIGCTL");
    let bin = base.split_whitespace().next().unwrap().to_owned();
    let id = tenant_id(tenant);
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let out = std::process::Command::new(&bin)
            .args([
                "--endpoint",
                &format!("http://{http}"),
                "-o",
                "json",
                "unit",
                "list",
                "--leading",
            ])
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&out.stdout);
        if text.contains(&format!("\"unit\":{id}")) || text.contains(&format!("\"unit\": {id}")) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "node {n} never led the unit: {text}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// The tenant's id: `SPRIG_LIVE_TENANT_ID`, else the stack's tenants file
/// (`$SPRIG_LIVE_STATE/tenants`: name and id per line).
fn tenant_id(tenant: &str) -> u64 {
    if let Ok(v) = std::env::var("SPRIG_LIVE_TENANT_ID") {
        return v.parse().unwrap();
    }
    let f = std::fs::read_to_string(format!("{}/tenants", var("SPRIG_LIVE_STATE"))).unwrap();
    f.lines()
        .rev()
        .filter_map(|l| l.split_once(' '))
        .filter(|(n, _)| *n == tenant)
        .find_map(|(_, id)| id.trim().parse().ok())
        .expect("the tenant in the stack's tenants file")
}

async fn admin(addr: &str) -> mysql_async::Conn {
    let (host, port) = addr.split_once(':').unwrap();
    let opts = mysql_async::OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(var("SPRIG_LIVE_USER")))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .prefer_socket(false)
        .ssl_opts(mysql_async::SslOpts::default().with_danger_accept_invalid_certs(true));
    mysql_async::Conn::new(opts).await.unwrap()
}

#[ignore = "live: tools/live/stack.sh up 3 with placement on, and a tenant"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn redis_sessions_follow_the_leader_with_their_identity() {
    let tenant = var("SPRIG_LIVE_TENANT");
    let tenant_user = var("SPRIG_LIVE_USER");
    let app_user = tenant_user
        .split_once('.')
        .map_or(tenant_user.as_str(), |(_, u)| u)
        .to_owned();
    let app_pw = var("SPRIG_LIVE_PASSWORD");
    lead_on(&tenant, 1).await;
    // The Redis databases' SQL database, then keys as the tenant's
    // administrator, two users and a key policy: each user sees its own
    // prefix (and everyone alice's, so the read-only user reads one).
    let mut sql = admin(&var("SPRIG_LIVE_GW1_MYSQL")).await;
    sql.query_drop("CREATE DATABASE IF NOT EXISTS redis")
        .await
        .unwrap();
    let mut a = Raw::connect(&var("SPRIG_LIVE_GW1_REDIS"), &app_user, &app_pw, "setup").await;
    for (k, v) in [("mvt_alice:k1", "a"), ("mvt_bob:k1", "b")] {
        assert_eq!(a.cmd(&["SET", k, v]).await, Reply::Ok("OK".into()));
    }
    for u in ["mvt_alice", "mvt_ro"] {
        let _ = sql
            .query_drop(format!("DROP USER IF EXISTS '{u}'@'%'"))
            .await;
        sql.query_drop(format!("CREATE USER '{u}'@'%' IDENTIFIED BY '{PW}'"))
            .await
            .unwrap();
    }
    sql.query_drop("GRANT SELECT, INSERT, UPDATE, DELETE ON redis.* TO 'mvt_alice'@'%'")
        .await
        .unwrap();
    sql.query_drop("GRANT SELECT ON redis.* TO 'mvt_ro'@'%'")
        .await
        .unwrap();
    let _ = sql
        .query_drop("DROP POLICY IF EXISTS mvt_own ON redis.db0")
        .await;
    sql.query_drop(
        "CREATE POLICY mvt_own ON redis.db0 USING (k LIKE CONCAT(SUBSTRING_INDEX(CURRENT_USER(), '@', 1), ':%') OR k LIKE 'mvt_alice:%')",
    )
    .await
    .unwrap();
    sql.query_drop("ALTER TABLE redis.db0 ENABLE ROW LEVEL SECURITY")
        .await
        .unwrap();
    // Through gateway 2 (handed to the leader, node 1) and straight to it.
    let mut alice2 = Raw::connect(&var("SPRIG_LIVE_GW2_REDIS"), "mvt_alice", PW, "mv-a2").await;
    let mut ro2 = Raw::connect(&var("SPRIG_LIVE_GW2_REDIS"), "mvt_ro", PW, "mv-r2").await;
    let mut alice1 = Raw::connect(&var("SPRIG_LIVE_GW1_REDIS"), "mvt_alice", PW, "mv-a1").await;
    let mut ro1 = Raw::connect(&var("SPRIG_LIVE_GW1_REDIS"), "mvt_ro", PW, "mv-r1").await;
    let before2 = checks(&mut alice2, &mut ro2, "via gw2, leader 1").await;
    let before1 = checks(&mut alice1, &mut ro1, "on gw1, leader 1").await;
    assert_eq!(
        before2.own,
        Reply::Bulk(Some(b"a".to_vec())),
        "own key read"
    );
    assert_eq!(
        before2.hidden,
        Reply::Bulk(None),
        "another user's key hidden"
    );
    assert_eq!(
        before2.rls_write, "39363",
        "a write outside the user's keys"
    );
    assert_eq!(
        before2.unguarded, "39366",
        "a command row-level security can't guard"
    );
    assert!(
        before2.ro_write == "1142" || before2.ro_write.starts_with("Err"),
        "a read-only user's write is refused: {}",
        before2.ro_write
    );
    // The leadership moves to node 3; the connections stay idle meanwhile.
    lead_on(&tenant, 3).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let after2 = checks(&mut alice2, &mut ro2, "via gw2, leader 3").await;
    let after1 = checks(&mut alice1, &mut ro1, "on gw1, leader 3").await;
    assert_eq!(
        after2,
        Seen {
            name: Reply::Bulk(Some(b"mv-a2".to_vec())),
            ..before2
        },
        "via gw2"
    );
    assert_eq!(
        after1,
        Seen {
            name: Reply::Bulk(Some(b"mv-a1".to_vec())),
            ..before1
        },
        "on gw1"
    );
    // And a write of its own goes through on the new leader.
    assert_eq!(
        alice2.cmd(&["SET", "mvt_alice:k2", "z"]).await,
        Reply::Ok("OK".into())
    );
    assert_eq!(
        alice1.cmd(&["GET", "mvt_alice:k2"]).await,
        Reply::Bulk(Some(b"z".to_vec()))
    );
    // Back to node 1: the sessions move again.
    lead_on(&tenant, 1).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let again2 = checks(&mut alice2, &mut ro2, "via gw2, leader 1 again").await;
    assert_eq!(
        again2,
        Seen {
            name: Reply::Bulk(Some(b"mv-a2".to_vec())),
            ..after2
        },
        "moved back"
    );
    let _ = sql
        .query_drop("ALTER TABLE redis.db0 DISABLE ROW LEVEL SECURITY")
        .await;
    let _ = sql
        .query_drop("DROP POLICY IF EXISTS mvt_own ON redis.db0")
        .await;
}
