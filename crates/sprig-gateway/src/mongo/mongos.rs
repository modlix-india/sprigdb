//! The `mongos` presentation of a tenant's sharded collections (N2 M15
//! step 3b, SE1650): what `sh.status()`, `listShards` and the `config`
//! database show a MongoDB tool, built from this node's engine and the
//! gateway registry. Nothing is stored for it: there are no config
//! servers.
//!
//! ```text
//! config.shards       one shard per ready gateway with a MongoDB listener:
//!                     _id = its gateway id, host = "<id>/<addr>:<port>"
//! config.mongos       the same gateways, as routers
//! config.databases    each database of the tenant's collections; primary =
//!                     the gateway leading the tenant's unit
//! config.collections  each sharded collection: key {_id: "hashed"}
//!                     (SE1649), its uuid, noBalance (no MongoDB balancer)
//! config.chunks       one chunk per shard unit of a sharded collection:
//!                     min/max = its routing-hash range as MongoDB's hashed
//!                     values (NumberLong; MinKey/MaxKey at the ends),
//!                     shard = the gateway leading that unit now
//! config.version      the cluster id (from the tenant id)
//! others              empty (settings, tags, locks, changelog, actionlog)
//! admin $shardedDataDistribution: per sharded collection and leading
//!                     gateway, its documents and bytes (bytes from the
//!                     store's size estimate of each shard; documents the
//!                     collection's count shared by those bytes); a
//!                     count that can't be read fails the command, as a
//!                     mongos does when a shard can't answer (SE2404)
//! listShards, balancerStatus (mode "off": SprigDB's placement moves shard
//! units, not a MongoDB balancer), balancerCollectionStatus, isdbgrid,
//! getShardMap
//! ```
//!
//! A user sees the databases, collections and chunks of collections it
//! holds a privilege on. Reads of `config` take MongoDB's `find`,
//! `aggregate` (the in-gateway stages), `count`, `distinct` and
//! `listCollections`; writes to it are refused as MongoDB refuses them to a
//! user (13).

use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use bson::{Bson, Document, doc};
use sprig_auth::authz::Action;
use sprig_engine::shards;
use sprig_proto_mongo::errors::{MongoError, code};

use super::commands::owner;
use super::conn::Conn;
use crate::node_engine::{self, UnitLeader};
use crate::registry::{self, GatewayState};

/// How long the gateway records are reused.
const TTL: Duration = Duration::from_secs(1);

/// The `config` collections answered (the rest of MongoDB's are empty).
const CONFIG: [&str; 11] = [
    "actionlog",
    "changelog",
    "chunks",
    "collections",
    "databases",
    "locks",
    "mongos",
    "settings",
    "shards",
    "tags",
    "version",
];

/// A gateway as a shard and a router.
#[derive(Debug, Clone)]
struct Node {
    id: String,
    /// `addr:port` of its MongoDB listener.
    host: String,
    raft: Option<u64>,
}

type Nodes = Mutex<Option<(Instant, Vec<Node>)>>;

fn cache() -> &'static Nodes {
    static N: Nodes = Mutex::new(None);
    &N
}

/// The ready gateways with a MongoDB listener (read at most once a second;
/// this gateway alone when the registry can't be read).
async fn nodes(c: &mut Conn) -> Vec<Node> {
    // Owned before any await (a connection isn't `Sync`).
    let store = c.shared.d.dc_store.clone();
    let me = c.shared.d.gateway_id.clone();
    read_nodes(store, me).await
}

async fn read_nodes(
    store: Option<std::sync::Arc<dyn sprig_meta::MetaStore>>,
    me: String,
) -> Vec<Node> {
    if let Some((at, n)) = cache()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        && at.elapsed() < TTL
    {
        return n.clone();
    }
    let mut list = Vec::new();
    if let Some(store) = &store {
        match registry::list(store.as_ref()).await {
            Ok(records) => {
                for r in records.iter().filter(|r| r.state == GatewayState::Ready) {
                    let Some(port) = r.listeners.get("mongo") else {
                        continue;
                    };
                    list.push(Node {
                        id: r.gateway_id.clone(),
                        host: format!("{}:{port}", r.addr),
                        raft: r.raft_node,
                    });
                }
            }
            Err(e) => tracing::warn!(error = %e, "mongos: gateway records unreadable"),
        }
    }
    list.sort_by(|a, b| a.id.cmp(&b.id));
    if list.is_empty() {
        list.push(Node {
            id: me,
            host: "localhost:27017".to_owned(),
            raft: None,
        });
    } else {
        *cache().lock().unwrap_or_else(PoisonError::into_inner) =
            Some((Instant::now(), list.clone()));
    }
    list
}

/// The gateway leading `unit` (this one when it leads it, or when no leader
/// is known now: it serves the unit's keys anyway).
fn leader_of(nodes: &[Node], me: &str, unit: u64) -> String {
    match node_engine::unit_leader(unit) {
        UnitLeader::Node(id) => nodes
            .iter()
            .find(|n| n.raft == Some(id))
            .map_or_else(|| me.to_owned(), |n| n.id.clone()),
        UnitLeader::Here | UnitLeader::Any | UnitLeader::Unknown => me.to_owned(),
    }
}

/// MongoDB's hashed value of routing hash `h` (signed, so the order holds:
/// hash 0 is the smallest `NumberLong`).
#[allow(clippy::cast_possible_wrap)]
fn hashed_value(h: u64) -> i64 {
    (h ^ (1 << 63)) as i64
}

fn ts(secs: u64, i: u32) -> Bson {
    Bson::Timestamp(bson::Timestamp {
        time: u32::try_from(secs).unwrap_or(u32::MAX),
        increment: i,
    })
}

fn uuid(bytes: &[u8; 16]) -> Bson {
    Bson::Binary(bson::Binary {
        subtype: bson::spec::BinarySubtype::Uuid,
        bytes: bytes.to_vec(),
    })
}

fn oid(seed: &[u8]) -> bson::oid::ObjectId {
    let mut b = [0u8; 12];
    for (i, x) in seed.iter().enumerate() {
        b[i % 12] ^= *x;
    }
    bson::oid::ObjectId::from_bytes(b)
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// One sharded collection: its record and its shard ranges.
struct Sharded {
    db: String,
    name: String,
    uuid: [u8; 16],
    object: u32,
    /// `(lo, shard)` by rising `lo`.
    ranges: Vec<(u64, u32)>,
}

/// The tenant's collections the user holds a privilege on: every database
/// name, and the sharded ones.
fn collections(c: &mut Conn) -> Result<(Vec<String>, Vec<Sharded>), MongoError> {
    let tenant = owner(c).tenant;
    let Some(s) = super::engine::store() else {
        return Ok((Vec::new(), Vec::new()));
    };
    let e = node_engine::engine().ok();
    let sql = c.sql()?;
    let mut dbs = Vec::new();
    let mut sharded = Vec::new();
    for coll in s.list(tenant, None)? {
        let m = &coll.meta;
        if m.view().is_some() || !sees(sql, &m.db, &m.name) {
            continue;
        }
        if !dbs.contains(&m.db) {
            dbs.push(m.db.clone());
        }
        if let Some(map) = e
            .as_ref()
            .and_then(|e| e.object_map(tenant, coll.space.object))
        {
            sharded.push(Sharded {
                db: m.db.clone(),
                name: m.name.clone(),
                uuid: m.uuid,
                object: coll.space.object,
                ranges: map.ranges.clone(),
            });
        }
    }
    dbs.sort();
    sharded.sort_by(|a, b| (&a.db, &a.name).cmp(&(&b.db, &b.name)));
    Ok((dbs, sharded))
}

/// Whether the user holds any privilege on `db.coll`.
fn sees(sql: &super::sql::SqlSession, db: &str, coll: &str) -> bool {
    [
        Action::Select,
        Action::Insert,
        Action::Update,
        Action::Alter,
    ]
    .iter()
    .any(|a| sql.holds_privilege_on(*a, db, Some(coll)) == Some(true))
}

fn shard_docs(nodes: &[Node], started: u64) -> Vec<Document> {
    nodes
        .iter()
        .map(|n| {
            doc! {
                "_id": &n.id,
                "host": format!("{}/{}", n.id, n.host),
                "state": 1,
                "topologyTime": ts(started, 1),
                "replSetConfigVersion": -1i64,
            }
        })
        .collect()
}

/// The documents of `config.<coll>` (empty for the collections SprigDB
/// keeps nothing in).
async fn config_docs(c: &mut Conn, coll: &str) -> Result<Vec<Document>, MongoError> {
    let tenant = owner(c).tenant;
    let started = now_secs().saturating_sub(c.shared.started.elapsed().as_secs());
    let me = c.shared.d.gateway_id.clone();
    Ok(match coll {
        "shards" => shard_docs(&nodes(c).await, started),
        "mongos" => {
            let version = c.shared.settings().server_version.clone();
            let up = i64::try_from(c.shared.started.elapsed().as_secs()).unwrap_or(i64::MAX);
            nodes(c)
                .await
                .iter()
                .map(|n| {
                    doc! {
                        "_id": &n.host,
                        "advisoryHostFQDNs": [],
                        "created": bson::DateTime::from_millis(i64::try_from(started * 1000).unwrap_or(0)),
                        "mongoVersion": &version,
                        "ping": bson::DateTime::now(),
                        "up": up,
                        "waiting": true,
                    }
                })
                .collect()
        }
        "version" => vec![doc! {"_id": 1, "clusterId": oid(&tenant.to_be_bytes())}],
        "databases" => {
            let nodes = nodes(c).await;
            let primary = leader_of(&nodes, &me, tenant);
            let (dbs, _) = collections(c)?;
            dbs.iter()
                .map(|d| {
                    let mut u = [0u8; 16];
                    for (i, b) in d.bytes().chain(tenant.to_be_bytes()).enumerate() {
                        u[i % 16] ^= b;
                    }
                    doc! {
                        "_id": d,
                        "primary": &primary,
                        "version": {"uuid": uuid(&u), "timestamp": ts(started, 1), "lastMod": 1},
                    }
                })
                .collect()
        }
        "collections" => {
            let (_, sharded) = collections(c)?;
            sharded
                .iter()
                .map(|s| {
                    doc! {
                        "_id": format!("{}.{}", s.db, s.name),
                        "lastmodEpoch": oid(&s.uuid),
                        "lastmod": bson::DateTime::from_millis(i64::try_from(started * 1000).unwrap_or(0)),
                        "timestamp": ts(started, 1),
                        "uuid": uuid(&s.uuid),
                        "key": {"_id": "hashed"},
                        "unique": false,
                        "noBalance": true,
                    }
                })
                .collect()
        }
        "chunks" => {
            let nodes = nodes(c).await;
            let (_, sharded) = collections(c)?;
            let mut out = Vec::new();
            for s in &sharded {
                for (i, (lo, shard)) in s.ranges.iter().enumerate() {
                    let unit = shards::shard_unit(tenant, *shard).map_or(tenant, |u| u.0);
                    let at = leader_of(&nodes, &me, unit);
                    let min = if i == 0 {
                        Bson::MinKey
                    } else {
                        Bson::Int64(hashed_value(*lo))
                    };
                    let max = s
                        .ranges
                        .get(i + 1)
                        .map_or(Bson::MaxKey, |(hi, _)| Bson::Int64(hashed_value(*hi)));
                    let mut seed = s.uuid.to_vec();
                    seed.extend_from_slice(&shard.to_be_bytes());
                    out.push(doc! {
                        "_id": oid(&seed),
                        "uuid": uuid(&s.uuid),
                        "min": {"_id": min},
                        "max": {"_id": max},
                        "shard": &at,
                        "lastmod": ts(1, u32::try_from(i).unwrap_or(0)),
                        "onCurrentShardSince": ts(started, 1),
                        "history": [{"validAfter": ts(started, 1), "shard": &at}],
                        "sprigShardUnit": i64::try_from(unit).unwrap_or(i64::MAX),
                    });
                }
            }
            out
        }
        _ => Vec::new(),
    })
}

/// How long [`sizes_retried`] retries a transient error.
const SIZES_RETRY_FOR: Duration = Duration::from_secs(10);

/// Whether `e` is one a retry can get past: a write conflict (a lock or a
/// split's cutover in the way) or a leadership that moved.
fn transient(e: &MongoError) -> bool {
    e.code == code::WRITE_CONFLICT
        || (e.code == code::NOT_WRITABLE_PRIMARY && e.labels.contains(&"RetryableWriteError"))
}

/// The sizes of `coll`, read again through transient errors for up to
/// [`SIZES_RETRY_FOR`] (right after `shardCollection` the new shard units'
/// leaders are still spreading). Past that, or on any other error, the
/// error: a `mongos` fails the command when a shard can't answer
/// (code 6, host unreachable), it never counts the shard's documents as 0 (SE2404).
async fn sizes_retried(
    store: &sprig_doc::docstore::DocStore,
    coll: &sprig_doc::docstore::Coll,
) -> Result<sprig_doc::docstore::stats::Sizes, MongoError> {
    let until = Instant::now() + SIZES_RETRY_FOR;
    let mut attempt = 0u32;
    loop {
        match store.sizes(coll) {
            Err(e) if transient(&e) && Instant::now() < until => {
                attempt += 1;
                let ms = (5u64 << attempt.min(7)).min(500);
                tokio::time::sleep(Duration::from_millis(ms)).await;
            }
            r => return r,
        }
    }
}

/// `$shardedDataDistribution`: per sharded collection, its documents and
/// bytes by leading gateway.
async fn distribution(c: &mut Conn) -> Result<Vec<Document>, MongoError> {
    let tenant = owner(c).tenant;
    let me = c.shared.d.gateway_id.clone();
    let nodes = nodes(c).await;
    let (_, sharded) = collections(c)?;
    let (Some(store), Ok(engine)) = (super::engine::store(), node_engine::engine()) else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    for sh in &sharded {
        // A collection dropped since `collections` read it has none; a
        // read that fails is retried, then fails the command (SE2404).
        let name = sprig_doc::docstore::Name::new(&sh.db, &sh.name);
        let count = match store.coll(tenant, &name)? {
            Some(coll) => sizes_retried(&store, &coll).await?.count,
            None => 0,
        };
        // Per leading gateway: bytes and shard units.
        let mut by: Vec<(String, u64, u64)> = Vec::new();
        for (_, shard) in &sh.ranges {
            let unit = shards::shard_unit(tenant, *shard).map_or(tenant, |u| u.0);
            let at = leader_of(&nodes, &me, unit);
            let bytes = engine.store().approx_size(
                sprig_engine::Cf::Data,
                &sprig_engine::keys::object_range(tenant, *shard, sh.object),
            );
            match by.iter_mut().find(|(name, _, _)| *name == at) {
                Some((_, sum, units)) => {
                    *sum += bytes;
                    *units += 1;
                }
                None => by.push((at, bytes, 1)),
            }
        }
        // Documents shared by bytes; by shard units while the store's
        // estimate is still empty (recent writes not flushed yet).
        let bytes: u64 = by.iter().map(|(_, sum, _)| *sum).sum();
        let units: u64 = by.iter().map(|(_, _, held)| *held).sum::<u64>().max(1);
        let total = u64::try_from(count.max(0)).unwrap_or(0);
        let mut left = total;
        let last = by.len().saturating_sub(1);
        let shards: Vec<Bson> = by
            .iter()
            .enumerate()
            .map(|(k, (name, sum, held))| {
                let share = if bytes > 0 {
                    u128::from(total) * u128::from(*sum) / u128::from(bytes)
                } else {
                    u128::from(total) * u128::from(*held) / u128::from(units)
                };
                // The last gateway takes what rounding left.
                let docs = if k == last {
                    u128::from(left)
                } else {
                    share.min(u128::from(left))
                };
                left -= u64::try_from(docs).unwrap_or(left);
                Bson::Document(doc! {
                    "shardName": name,
                    "numOrphanedDocs": 0i64,
                    "numOwnedDocuments": i64::try_from(docs).unwrap_or(i64::MAX),
                    "ownedSizeBytes": i64::try_from(*sum).unwrap_or(i64::MAX),
                    "orphanedSizeBytes": 0i64,
                })
            })
            .collect();
        out.push(doc! {"ns": format!("{}.{}", sh.db, sh.name), "shards": shards});
    }
    Ok(out)
}

fn run_stages(
    c: &Conn,
    mut docs: Vec<Document>,
    stages: &[Document],
) -> Result<Vec<Document>, MongoError> {
    let lim = sprig_doc::agg::AggLimits {
        stage_bytes: c.shared.engine.agg_stage_bytes(),
        now: bson::DateTime::now(),
    };
    for st in stages {
        docs = sprig_doc::agg::run_stage(docs, st, &lim)?;
    }
    Ok(docs)
}

fn batch(ns: &str, docs: Vec<Document>) -> Document {
    doc! {"cursor": {"firstBatch": docs.into_iter().map(Bson::Document).collect::<Vec<_>>(), "id": 0i64, "ns": ns}, "ok": 1.0}
}

fn pipeline(body: &Document) -> Vec<Document> {
    body.get_array("pipeline")
        .map(|p| p.iter().filter_map(|s| s.as_document().cloned()).collect())
        .unwrap_or_default()
}

/// Answers the command when it belongs to the `mongos` presentation:
/// `None` sends it on.
pub(super) async fn route(
    c: &mut Conn,
    name: &str,
    body: &Document,
    db: &str,
) -> Option<Result<Document, MongoError>> {
    if owner(c).tenant == 0 {
        return None;
    }
    match name {
        "listShards" => {
            let started = now_secs().saturating_sub(c.shared.started.elapsed().as_secs());
            let shards: Vec<Bson> = shard_docs(&nodes(c).await, started)
                .into_iter()
                .map(Bson::Document)
                .collect();
            return Some(Ok(doc! {"shards": shards, "ok": 1.0}));
        }
        "balancerStatus" => {
            return Some(Ok(doc! {
                "mode": "off",
                "inBalancerRound": false,
                "numBalancerRounds": 0i64,
                "note": "SprigDB's placement moves shard units and their leaders itself; MongoDB's balancer doesn't run",
                "ok": 1.0,
            }));
        }
        "balancerCollectionStatus" => {
            return Some(Ok(
                doc! {"chunkSize": 128, "balancerCompliant": true, "ok": 1.0},
            ));
        }
        "isdbgrid" => {
            let me = c.shared.d.gateway_id.clone();
            return Some(Ok(doc! {"isdbgrid": 1, "hostname": me, "ok": 1.0}));
        }
        "getShardMap" => {
            let mut map = Document::new();
            let mut hosts = Document::new();
            let mut conns = Document::new();
            for n in nodes(c).await {
                let cs = format!("{}/{}", n.id, n.host);
                map.insert(n.id.clone(), cs.clone());
                hosts.insert(n.host.clone(), n.id.clone());
                conns.insert(cs, n.id.clone());
            }
            return Some(Ok(
                doc! {"map": map, "hosts": hosts, "connStrings": conns, "ok": 1.0},
            ));
        }
        "aggregate"
            if db == "admin"
                && pipeline(body)
                    .first()
                    .is_some_and(|s| s.contains_key("$shardedDataDistribution")) =>
        {
            let p = pipeline(body);
            let r = match distribution(c).await {
                Ok(docs) => run_stages(c, docs, &p[1..]).map(|d| batch("admin.$cmd.aggregate", d)),
                Err(e) => Err(e),
            };
            return Some(r);
        }
        _ => {}
    }
    if db != "config" {
        return None;
    }
    config_command(c, name, body).await
}

/// A command on the `config` database (see the module docs).
#[allow(clippy::too_many_lines)] // one arm per command
async fn config_command(
    c: &mut Conn,
    name: &str,
    body: &Document,
) -> Option<Result<Document, MongoError>> {
    let coll = body.get_str(name).ok().map(str::to_owned);
    Some(match name {
        "find" | "aggregate" | "count" | "distinct" => {
            let coll = coll.unwrap_or_default();
            let ns = format!("config.{coll}");
            let docs = match config_docs(c, &coll).await {
                Ok(d) => d,
                Err(e) => return Some(Err(e)),
            };
            let mut stages = Vec::new();
            match name {
                "find" => {
                    if let Ok(f) = body.get_document("filter") {
                        stages.push(doc! {"$match": f.clone()});
                    }
                    if let Ok(s) = body.get_document("sort") {
                        stages.push(doc! {"$sort": s.clone()});
                    }
                    if let Some(n) = body.get("skip").and_then(sprig_doc::filter::as_i64) {
                        stages.push(doc! {"$skip": n});
                    }
                    if let Some(n) = body
                        .get("limit")
                        .and_then(sprig_doc::filter::as_i64)
                        .filter(|n| *n != 0)
                    {
                        stages.push(doc! {"$limit": n.abs()});
                    }
                    if let Ok(p) = body.get_document("projection")
                        && !p.is_empty()
                    {
                        stages.push(doc! {"$project": p.clone()});
                    }
                    run_stages(c, docs, &stages).map(|d| batch(&ns, d))
                }
                "aggregate" => run_stages(c, docs, &pipeline(body)).map(|d| batch(&ns, d)),
                "count" => {
                    if let Ok(q) = body.get_document("query") {
                        stages.push(doc! {"$match": q.clone()});
                    }
                    run_stages(c, docs, &stages).map(|d| {
                        doc! {"n": i64::try_from(d.len()).unwrap_or(i64::MAX), "ok": 1.0}
                    })
                }
                _ => {
                    if let Ok(q) = body.get_document("query") {
                        stages.push(doc! {"$match": q.clone()});
                    }
                    let key = body.get_str("key").unwrap_or("_id").to_owned();
                    run_stages(c, docs, &stages).map(|d| {
                        let mut vals: Vec<Bson> = Vec::new();
                        for x in d {
                            if let Some(v) = x.get(&key)
                                && !vals.contains(v)
                            {
                                vals.push(v.clone());
                            }
                        }
                        doc! {"values": vals, "ok": 1.0}
                    })
                }
            }
        }
        "listCollections" => {
            let docs: Vec<Document> = CONFIG
                .iter()
                .map(|n| doc! {"name": *n, "type": "collection", "options": {}, "info": {"readOnly": true}})
                .collect();
            let p = body
                .get_document("filter")
                .ok()
                .map(|f| vec![doc! {"$match": f.clone()}])
                .unwrap_or_default();
            run_stages(c, docs, &p).map(|d| batch("config.$cmd.listCollections", d))
        }
        "insert" | "update" | "delete" | "findAndModify" | "findandmodify" | "create" | "drop"
        | "createIndexes" => Err(MongoError::new(
            code::UNAUTHORIZED,
            format!(
                "not authorized on config to execute command {name}: SprigDB answers the config \
                 database from the engine's shard maps and keeps nothing in it"
            ),
        )),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashed_values_keep_the_order_of_routing_hashes() {
        assert_eq!(hashed_value(0), i64::MIN);
        assert_eq!(hashed_value(1 << 63), 0);
        assert_eq!(hashed_value(u64::MAX), i64::MAX);
        let hs = [
            0u64,
            1,
            1 << 62,
            (1 << 63) - 1,
            1 << 63,
            (3 << 62),
            u64::MAX,
        ];
        for w in hs.windows(2) {
            assert!(hashed_value(w[0]) < hashed_value(w[1]), "{w:?}");
        }
    }

    #[test]
    fn only_conflicts_and_moved_leaders_are_retried() {
        let wc = MongoError::new(code::WRITE_CONFLICT, "w");
        let moved = MongoError::new(code::NOT_WRITABLE_PRIMARY, "m").label("RetryableWriteError");
        let fenced = MongoError::new(code::NOT_WRITABLE_PRIMARY, "f");
        let other = MongoError::new(code::BAD_VALUE, "b");
        assert!(transient(&wc) && transient(&moved));
        assert!(!transient(&fenced) && !transient(&other));
    }
}
