//! Fault injection and Elle against Docker: the testkit's own tools.
//!
//! | Test | Variables |
//! |---|---|
//! | faultd, kill, pause | `SPRIG_TEST_FAULTD`, `SPRIG_TEST_DOCKER` |
//! | clock skew (libfaketime, in a throwaway container) | `SPRIG_TEST_DOCKER` (the first run builds the image, which needs the network) |
//! | Elle's checker | `SPRIG_TEST_ELLE` (the `sprigdb-elle:dev` image) |
//!
//! Faults touch only this test's own `sprig-sim-*` containers. (The cases
//! that ran through toxiproxy and Elle's list-append against the Compose
//! stack's MariaDB went with it; the engine's Elle run is
//! `tools/live/run.sh elle`.)

use mysql_async::prelude::Queryable;
use serde_json::json;
use sprig_testkit::faults::compose::{OwnContainer, docker};
use sprig_testkit::faults::elle::{ElleCli, ElleModel};
use sprig_testkit::faults::faultd::Faultd;
use sprig_testkit::faults::history::{History, OpKind};
use sprig_testkit::faults::{ComposeFaults, Faults, Node};
use sprig_testkit::{require_env, skip, unique_name};

async fn conn(url: &str) -> mysql_async::Result<mysql_async::Conn> {
    let o = mysql_async::Opts::from_url(url).expect("url");
    mysql_async::Conn::new(mysql_async::OptsBuilder::from_opts(o).prefer_socket(false)).await
}

fn ping(from: &str, ip: &str) -> bool {
    docker(&["exec", from, "ping", "-c", "1", "-W", "1", ip]).is_ok()
}

#[ignore = "live: needs SPRIG_TEST_DOCKER; tools/live/README.md"]
#[tokio::test]
async fn faultd_partitions_and_docker_faults_on_own_containers() {
    require_env!(skip::DOCKER);
    let sidecar = Faultd::new(&require_env!(skip::FAULTD));
    let net = unique_name("sprig-sim-net");
    docker(&["network", "create", &net]).unwrap();
    let cleanup_net = NetGuard(net.clone());
    let a = OwnContainer::run("a", &["--network", &net, "alpine:latest", "sleep", "600"]).unwrap();
    let b = OwnContainer::run("b", &["--network", &net, "alpine:latest", "sleep", "600"]).unwrap();
    let (ip_a, ip_b) = (a.ip().unwrap(), b.ip().unwrap());
    assert!(ping(a.name(), &ip_b));

    let faults = ComposeFaults::new(None, Some(sidecar));
    let (na, nb) = (Node::from(a.name()), Node::from(b.name()));
    faults
        .partition(std::slice::from_ref(&na), std::slice::from_ref(&nb))
        .await
        .unwrap();
    assert!(!ping(a.name(), &ip_b));
    assert!(!ping(b.name(), &ip_a));
    faults.heal_all().await.unwrap();
    assert!(ping(a.name(), &ip_b));

    // Pause freezes the container; heal unpauses it.
    let id = faults.pause(&nb).await.unwrap();
    let paused = docker(&["inspect", "-f", "{{.State.Paused}}", b.name()]).unwrap();
    assert_eq!(paused, "true");
    faults.heal(id).await.unwrap();
    // Kill restarts it: a new start time, still running.
    let started = docker(&["inspect", "-f", "{{.State.StartedAt}}", b.name()]).unwrap();
    faults.kill(&nb).await.unwrap();
    let state = docker(&[
        "inspect",
        "-f",
        "{{.State.Running}} {{.State.StartedAt}}",
        b.name(),
    ])
    .unwrap();
    assert!(
        state.starts_with("true ") && !state.ends_with(&started),
        "{state}"
    );
    drop((a, b));
    drop(cleanup_net);
}

/// Removes a Docker network on drop.
struct NetGuard(String);

impl Drop for NetGuard {
    fn drop(&mut self) {
        let _ = docker(&["network", "rm", &self.0]);
    }
}

#[ignore = "live: needs SPRIG_TEST_ELLE; tools/live/README.md"]
#[test]
fn elle_finds_write_skew() {
    let Some(elle) = ElleCli::from_env() else {
        skip::report_missing(skip::ELLE, module_path!());
        panic!("live test run without its environment: see tools/live/README.md");
    };
    let h = History::new();
    h.record(
        0,
        OpKind::Invoke,
        "txn",
        json!([["append", 1, 1], ["r", 2, null]]),
    );
    h.record(
        0,
        OpKind::Ok,
        "txn",
        json!([["append", 1, 1], ["r", 2, []]]),
    );
    h.record(
        1,
        OpKind::Invoke,
        "txn",
        json!([["append", 2, 1], ["r", 1, null]]),
    );
    h.record(
        1,
        OpKind::Ok,
        "txn",
        json!([["append", 2, 1], ["r", 1, []]]),
    );
    let v = elle
        .check(&h.records(), ElleModel::ListAppend, &["serializable"])
        .unwrap();
    assert_eq!(v.valid, Some(false), "{}", v.detail);
    assert!(
        v.anomalies.iter().any(|a| a.starts_with("G2")),
        "{:?}",
        v.anomalies
    );
}

async fn server_offset_ms(c: &mut mysql_async::Conn) -> i64 {
    let server: String = c
        .query_first("SELECT CAST(UNIX_TIMESTAMP(NOW(6)) AS CHAR)")
        .await
        .expect("now")
        .expect("a row");
    let ours = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("after 1970")
        .as_secs_f64();
    let server: f64 = server.parse().expect("a decimal");
    #[allow(clippy::cast_possible_truncation)]
    let ms = ((server - ours) * 1000.0).round() as i64;
    ms
}

/// libfaketime in a throwaway MariaDB: `skew_clock` moves the server's
/// `NOW()` forward and back while it runs; healing restores it. Shared
/// containers are refused.
#[ignore = "live: needs SPRIG_TEST_DOCKER; tools/live/README.md"]
#[tokio::test]
async fn clock_skew_in_an_own_faketime_container() {
    require_env!(skip::DOCKER);
    let db = sprig_testkit::faults::compose::OwnMariaDb::start_with_faketime(None, 931, 93)
        .await
        .unwrap();
    let mut c = conn(&db.url).await.unwrap();
    let faults = ComposeFaults::new(None, None);
    let node = Node::from(db.container.name());

    let before = server_offset_ms(&mut c).await;
    assert!(before.abs() < 1000, "unskewed: {before} ms");

    let ahead = faults.skew_clock(&node, 30_000, 0).await.unwrap();
    let off = server_offset_ms(&mut c).await;
    assert!((off - 30_000).abs() < 1500, "+30 s: {off} ms");
    faults.heal(ahead).await.unwrap();
    let off = server_offset_ms(&mut c).await;
    assert!(off.abs() < 1500, "healed: {off} ms");

    faults.skew_clock(&node, -20_000, 0).await.unwrap();
    let off = server_offset_ms(&mut c).await;
    assert!((off + 20_000).abs() < 1500, "-20 s: {off} ms");
    // Still a working server.
    let one: Option<u8> = c.query_first("SELECT 1").await.unwrap();
    assert_eq!(one, Some(1));
    faults.heal_all().await.unwrap();
    let off = server_offset_ms(&mut c).await;
    assert!(off.abs() < 1500, "healed: {off} ms");

    assert!(
        faults
            .skew_clock(&Node::from("sprigdb-dev-single-1"), 1000, 0)
            .await
            .is_err()
    );
    drop(c);
}
