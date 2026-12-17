//! MongoDB collections split into shard units by `shardCollection` (N2 M15
//! step 3a, SE1649), live on three replicated gateways:
//!
//! 1. `ms_1_a_collection_shards_by_id`: a collection with documents, a
//!    secondary index and a unique index is sharded with
//!    `{_id: "hashed"}`; its object leaves the tenant's unit for shard
//!    units (`shards:list` shows the job retired); every gateway reads the
//!    same back (count, point reads, an index read, `distinct`, a sort, an
//!    aggregation); writes after the split go through every gateway
//!    (inserts, updates, deletes, a multi-document transaction over
//!    several shards), the unique index still refuses a duplicate across
//!    shards (11000), and everything reads back alike; dropping the
//!    collection empties every shard.
//! 2. `ms_2_refusals`: the refusals: a shard key on other fields (39662),
//!    a hashed unique key (72), not on admin (13), a view (166); a
//!    collection with a text index can't be sharded (20); a sharded
//!    collection can't get a text or search index (20);
//!    the admin split route refuses a collection, pointing at
//!    shardCollection (39471); the ranged key `{_id: 1}` on a missing
//!    collection makes it, takes the key as hashed and says so; a second
//!    shardCollection answers ok.
//! 3. `ms_3_mongos_presentation` (step 3b, SE1650): what `sh.status()`
//!    reads answers on every gateway: `listShards` (one shard per gateway),
//!    `balancerStatus`, `isdbgrid`, `config.collections` (key hashed),
//!    `config.chunks` (one per shard unit, `MinKey` to `MaxKey`, on listed
//!    shards), `$shardedDataDistribution`, the other `config` reads; `config`
//!    is read-only (13).
//! 4. `ms_4_drop_database_while_shard_leaders_move` (SE2401): `dropDatabase`
//!    right after `shardCollection`, at growing delays, while the shard
//!    leaders spread: ok every time, nothing left.
//!
//! Needs the local stack of `tools/live/stack.sh` with three gateways and
//! placement on, and a tenant made by `stack.sh tenant`:
//!
//! ```sh
//! SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed "s/=\(.*\)/='\1'/; s/^/export /")"
//! cargo test -p sprig-gateway --test mongo_shards_live -- --ignored --nocapture --test-threads 1
//! ```
//!
//! With `SPRIGDB_ENGINE_SHARD_LEADERS=spread` (and the remote participant
//! on) the shard units are led on several nodes.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::many_single_char_names,
    missing_docs
)]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mongodb::bson::{Bson, Document, doc};
use serde_json::{Value, json};
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const NODES: u64 = 3;
const DB: &str = "m15docs";
const N: i64 = 1500;
/// Collection objects (`sprig_doc::docstore::layout::CATALOG + n`).
const COLLECTIONS: std::ops::RangeInclusive<u64> = 0x4D00_0001..=0x4DFF_FFFF;

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set: see the module's doc"))
}

async fn tenant_id() -> u64 {
    let cfg = EtcdConfig::new(vec![var("SPRIG_LIVE_ETCD")]);
    let global: Arc<dyn MetaStore> =
        Arc::new(EtcdStore::connect(Tier::Global, &cfg).await.unwrap());
    let name = var("SPRIG_LIVE_TENANT");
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

async fn http(addr: &str, path: &str, body: &Value) -> (u16, Value) {
    let b = body.to_string();
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "POST {path} HTTP/1.0\r\nHost: {addr}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\n\r\n{b}",
        b.len()
    );
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    s.read_to_end(&mut out).await.unwrap();
    let text = String::from_utf8_lossy(&out);
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    (status, serde_json::from_str(body).unwrap_or(Value::Null))
}

/// `shards:list` from the node that answers with the most jobs.
async fn jobs(tenant: u64) -> Vec<Value> {
    let mut best: Vec<Value> = Vec::new();
    for n in 1..=NODES {
        let (st, v) = http(
            &var(&format!("SPRIG_LIVE_GW{n}_HTTP")),
            "/admin/v1/engine/shards:list",
            &json!({"tenant": tenant}),
        )
        .await;
        if st == 200 {
            let j = v["jobs"].as_array().cloned().unwrap_or_default();
            if j.len() >= best.len() {
                best = j;
            }
        }
    }
    best
}

/// The jobs that split a collection out of the tenant's unit.
fn collection_jobs(js: &[Value]) -> BTreeSet<(u64, u64)> {
    js.iter()
        .filter_map(|j| {
            let o = j["objects"].as_array()?.first()?.as_u64()?;
            COLLECTIONS
                .contains(&o)
                .then(|| (j["job"].as_u64().unwrap_or(0), o))
        })
        .collect()
}

async fn client(n: u64) -> mongodb::Client {
    let uri = format!(
        "mongodb://{}:{}@{}/?authSource=admin&directConnection=true",
        var("SPRIG_LIVE_USER"),
        var("SPRIG_LIVE_PASSWORD"),
        var(&format!("SPRIG_LIVE_GW{n}_MONGO"))
    );
    mongodb::Client::with_uri_str(&uri).await.unwrap()
}

fn code_of(e: &mongodb::error::Error) -> i32 {
    match e.kind.as_ref() {
        mongodb::error::ErrorKind::Command(c) => c.code,
        mongodb::error::ErrorKind::Write(mongodb::error::WriteFailure::WriteError(w)) => w.code,
        _ => -1,
    }
}

async fn admin(c: &mongodb::Client, cmd: Document) -> Result<Document, (i32, String)> {
    c.database("admin")
        .run_command(cmd)
        .await
        .map_err(|e| (code_of(&e), e.to_string()))
}

/// What every gateway must read back from collection `c`: `count`
/// documents (`g` = `_id % 10`, `s` = `v<_id>`), the same through an
/// index as through a scan, none twice.
async fn check(n: u64, c: &mongodb::Collection<Document>, count: u64, ids: &[i64]) {
    let got = c.count_documents(doc! {}).await.unwrap();
    assert_eq!(got, count, "gw{n}: count");
    for id in ids {
        let d = c.find_one(doc! {"_id": id}).await.unwrap();
        let d = d.unwrap_or_else(|| panic!("gw{n}: _id {id} missing"));
        assert_eq!(d.get_str("s").unwrap(), format!("v{id}"), "gw{n}: _id {id}");
    }
    // An index read (g) against a scan.
    let by_index = c.count_documents(doc! {"g": 7}).await.unwrap();
    let mut scanned = 0u64;
    let mut cur = c.find(doc! {}).await.unwrap();
    let mut seen = BTreeSet::new();
    while cur.advance().await.unwrap() {
        let d = cur.deserialize_current().unwrap();
        if d.get_i64("g").ok() == Some(7) {
            scanned += 1;
        }
        assert!(
            seen.insert(d.get("_id").cloned().map(|b| b.to_string())),
            "gw{n}: a document twice"
        );
    }
    assert_eq!(seen.len() as u64, count, "gw{n}: full scan");
    assert_eq!(by_index, scanned, "gw{n}: index read of g = 7");
    // The unique index, sorted.
    let mut cur = c.find(doc! {}).sort(doc! {"u": 1}).limit(5).await.unwrap();
    let mut prev = i64::MIN;
    while cur.advance().await.unwrap() {
        let u = cur.deserialize_current().unwrap().get_i64("u").unwrap();
        assert!(u > prev, "gw{n}: sort by u");
        prev = u;
    }
    let d = c.distinct("g", doc! {}).await.unwrap();
    assert!(!d.is_empty(), "gw{n}: distinct");
    let mut agg = c
        .aggregate(vec![doc! {"$group": {"_id": Bson::Null, "n": {"$sum": 1}}}])
        .await
        .unwrap();
    assert!(agg.advance().await.unwrap(), "gw{n}: aggregate");
    let total = agg.deserialize_current().unwrap();
    let total = total
        .get_i32("n")
        .map(i64::from)
        .or_else(|_| total.get_i64("n"))
        .unwrap();
    assert_eq!(total as u64, count, "gw{n}: aggregate count");
}

fn docs(from: i64, to: i64) -> Vec<Document> {
    (from..to)
        .map(|i| doc! {"_id": i, "g": i % 10, "s": format!("v{i}"), "u": i * 3})
        .collect()
}

#[tokio::test]
#[ignore = "needs the live stack (see the module's doc)"]
async fn ms_1_a_collection_shards_by_id() {
    let tenant = tenant_id().await;
    let c1 = client(1).await;
    let _ = c1.database(DB).drop().await;
    let coll = c1.database(DB).collection::<Document>("c");
    coll.insert_many(docs(0, N)).await.unwrap();
    coll.create_index(mongodb::IndexModel::builder().keys(doc! {"g": 1}).build())
        .await
        .unwrap();
    coll.create_index(
        mongodb::IndexModel::builder()
            .keys(doc! {"u": 1})
            .options(
                mongodb::options::IndexOptions::builder()
                    .unique(true)
                    .build(),
            )
            .build(),
    )
    .await
    .unwrap();
    let before = collection_jobs(&jobs(tenant).await);

    // Sharded through another gateway.
    let c2 = client(2).await;
    let t0 = Instant::now();
    let r = admin(
        &c2,
        doc! {"shardCollection": format!("{DB}.c"), "key": {"_id": "hashed"}},
    )
    .await
    .unwrap();
    println!("shardCollection: {r} in {:?}", t0.elapsed());
    assert_eq!(r.get_str("collectionsharded").unwrap(), format!("{DB}.c"));
    let new: Vec<(u64, u64)> = loop {
        let now = collection_jobs(&jobs(tenant).await);
        let new: Vec<_> = now.difference(&before).copied().collect();
        if !new.is_empty() {
            break new;
        }
        assert!(t0.elapsed() < Duration::from_secs(30), "no split job seen");
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    assert_eq!(new.len(), 1, "one job: {new:?}");
    let (job, object) = new[0];
    // Retired everywhere it ran.
    loop {
        let mine: Vec<Value> = jobs(tenant)
            .await
            .into_iter()
            .filter(|j| j["job"].as_u64() == Some(job))
            .collect();
        if !mine.is_empty() && mine.iter().all(|j| j["phase"] == "retired") {
            println!("job {job} (object {object:#x}) retired: {mine:?}");
            assert_eq!(mine[0]["targets"].as_array().unwrap().len(), 4, "4 shards");
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(90),
            "job {job} didn't cut over: {mine:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    let ids: Vec<i64> = (0..N).step_by(37).collect();
    let mut clients = vec![c1.clone(), c2.clone(), client(3).await];
    for (i, c) in clients.iter().enumerate() {
        let n = i as u64 + 1;
        check(n, &c.database(DB).collection("c"), N as u64, &ids).await;
    }

    // Writes after the split, through every gateway.
    let mut count = N as u64;
    for (i, c) in clients.iter().enumerate() {
        let k = i as i64;
        let cc = c.database(DB).collection::<Document>("c");
        let from = N + k * 100;
        cc.insert_many(docs(from, from + 100)).await.unwrap();
        count += 100;
        // A duplicate of the unique index's value, from another shard's
        // document: refused.
        let dup = cc
            .insert_one(doc! {"_id": from + 1_000_000, "g": 0, "s": "dup", "u": 3 * (k + 5)})
            .await;
        let e = dup.expect_err("a duplicate u across shards is refused");
        assert!(format!("{e:?}").contains("11000"), "gw{}: {e:?}", k + 1);
        // Updates over every shard.
        let r = cc
            .update_many(doc! {"g": k}, doc! {"$set": {"touched": k}})
            .await
            .unwrap();
        assert!(r.modified_count > 0, "gw{}: update_many", k + 1);
        // Deletes.
        let r = cc
            .delete_many(doc! {"_id": {"$gte": from + 90, "$lt": from + 100}})
            .await
            .unwrap();
        assert_eq!(r.deleted_count, 10, "gw{}: delete_many", k + 1);
        count -= 10;
    }
    // A transaction over several shards.
    {
        let c = &clients[2];
        let cc = c.database(DB).collection::<Document>("c");
        let mut s = c.start_session().await.unwrap();
        s.start_transaction().await.unwrap();
        cc.insert_many(docs(10_000, 10_020))
            .session(&mut s)
            .await
            .unwrap();
        cc.delete_one(doc! {"_id": 1})
            .session(&mut s)
            .await
            .unwrap();
        s.commit_transaction().await.unwrap();
        count += 19;
    }
    let ids: Vec<i64> = (2..N).step_by(41).chain(10_000..10_020).collect();
    for (i, c) in clients.iter().enumerate() {
        let n = i as u64 + 1;
        let cc = c.database(DB).collection::<Document>("c");
        check(n, &cc, count, &ids).await;
        for k in 0..3i64 {
            let t = cc.count_documents(doc! {"touched": k}).await.unwrap();
            let g = cc.count_documents(doc! {"g": k}).await.unwrap();
            assert!(t > 0 && t <= g, "gw{n}: touched {k}: {t} of {g}");
        }
    }

    // Dropped: every shard emptied.
    clients[0]
        .database(DB)
        .collection::<Document>("c")
        .drop()
        .await
        .unwrap();
    for (i, c) in clients.iter().enumerate() {
        let got = c
            .database(DB)
            .collection::<Document>("c")
            .count_documents(doc! {})
            .await
            .unwrap();
        assert_eq!(got, 0, "gw{}: count after drop", i + 1);
    }
    clients[0].database(DB).drop().await.unwrap();
    clients.clear();
}

#[tokio::test]
#[ignore = "needs the live stack (see the module's doc)"]
async fn ms_2_refusals() {
    let tenant = tenant_id().await;
    let db = "m15docs2";
    let c = client(1).await;
    let _ = c.database(db).drop().await;
    let refused = |r: Result<Document, (i32, String)>, code: i32, what: &str| {
        let e = r.expect_err(what);
        assert_eq!(e.0, code, "{what}: {e:?}");
        e.1
    };
    let ns = |coll: &str| format!("{db}.{coll}");
    refused(
        admin(
            &c,
            doc! {"shardCollection": ns("a"), "key": {"a": "hashed"}},
        )
        .await,
        39662,
        "a key on another field",
    );
    refused(
        admin(
            &c,
            doc! {"shardCollection": ns("a"), "key": {"_id": "hashed"}, "unique": true},
        )
        .await,
        72,
        "a hashed unique key",
    );
    refused(
        c.database(db)
            .run_command(doc! {"shardCollection": ns("a"), "key": {"_id": "hashed"}})
            .await
            .map_err(|e| (code_of(&e), e.to_string())),
        13,
        "not on admin",
    );
    c.database(db)
        .run_command(doc! {"create": "v", "viewOn": "txt", "pipeline": []})
        .await
        .unwrap();
    refused(
        admin(&c, doc! {"shardCollection": ns("v"), "key": {"_id": 1}}).await,
        166,
        "a view",
    );
    // A text index: refused before, and after.
    let txt = c.database(db).collection::<Document>("txt");
    txt.insert_one(doc! {"_id": 1, "s": "hello world"})
        .await
        .unwrap();
    txt.create_index(
        mongodb::IndexModel::builder()
            .keys(doc! {"s": "text"})
            .build(),
    )
    .await
    .unwrap();
    let m = refused(
        admin(
            &c,
            doc! {"shardCollection": ns("txt"), "key": {"_id": "hashed"}},
        )
        .await,
        20,
        "a collection with a text index",
    );
    assert!(m.contains("text"), "{m}");

    // The ranged key, on a missing collection: made, taken as hashed.
    let r = admin(&c, doc! {"shardCollection": ns("r"), "key": {"_id": 1}})
        .await
        .unwrap();
    println!("ranged: {r}");
    assert!(r.get_str("note").unwrap().contains("hashed"), "{r}");
    let names = c.database(db).list_collection_names().await.unwrap();
    assert!(names.contains(&"r".to_owned()), "{names:?}");
    // Again: ok.
    let r2 = admin(
        &c,
        doc! {"shardCollection": ns("r"), "key": {"_id": "hashed"}},
    )
    .await
    .unwrap();
    assert_eq!(r2.get_str("collectionsharded").unwrap(), ns("r"));
    let rc = c.database(db).collection::<Document>("r");
    rc.insert_many((0..50).map(|i| doc! {"_id": i, "s": "x"}))
        .await
        .unwrap();
    // No text or search index on a sharded collection.
    let e = rc
        .create_index(
            mongodb::IndexModel::builder()
                .keys(doc! {"s": "text"})
                .build(),
        )
        .await
        .expect_err("a text index on a sharded collection");
    assert_eq!(code_of(&e), 20, "{e:?}");
    let e = c
        .database(db)
        .run_command(doc! {"createSearchIndexes": "r", "indexes": [
            {"name": "f", "definition": {"mappings": {"dynamic": true}}}
        ]})
        .await
        .expect_err("a search index on a sharded collection");
    assert_eq!(code_of(&e), 20, "{e:?}");
    // An ordinary index is fine.
    rc.create_index(mongodb::IndexModel::builder().keys(doc! {"s": 1}).build())
        .await
        .unwrap();
    assert_eq!(rc.count_documents(doc! {"s": "x"}).await.unwrap(), 50);

    // The admin split route refuses a collection, pointing at
    // shardCollection.
    let objs: BTreeSet<u64> = {
        let (st, v) = http(
            &var("SPRIG_LIVE_GW1_HTTP"),
            "/admin/v1/engine/shards:list",
            &json!({"tenant": tenant}),
        )
        .await;
        assert_eq!(st, 200, "{v}");
        v["objects"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|o| o["object"].as_u64())
            .filter(|o| COLLECTIONS.contains(o))
            .collect()
    };
    let o = *objs.iter().next().expect("a collection object in shard 0");
    let mut said = String::new();
    for n in 1..=NODES {
        let (st, v) = http(
            &var(&format!("SPRIG_LIVE_GW{n}_HTTP")),
            "/admin/v1/engine/shards:split",
            &json!({"tenant": tenant, "object": o, "ways": 2}),
        )
        .await;
        assert_ne!(st, 200, "a collection split by the route: {v}");
        said = v.to_string();
        if said.contains("shardCollection") {
            break;
        }
    }
    assert!(
        said.contains("39471") && said.contains("shardCollection"),
        "{said}"
    );
    c.database(db).drop().await.unwrap();
}

/// What `sh.status()` reads (its commands as a MongoDB 8.0 `mongosh` sends
/// them to a `mongos`), and the answers' shape for a sharded collection.
#[tokio::test]
#[ignore = "needs the live stack (see the module's doc)"]
async fn ms_3_mongos_presentation() {
    let db = "m15docs3";
    let c = client(1).await;
    let _ = c.database(db).drop().await;
    let coll = c.database(db).collection::<Document>("p");
    coll.insert_many(docs(0, 400)).await.unwrap();
    let r = admin(
        &c,
        doc! {"shardCollection": format!("{db}.p"), "key": {"_id": "hashed"}, "numInitialChunks": 3},
    )
    .await
    .unwrap();
    println!("shardCollection: {r}");
    let cfg = c.database("config");
    for n in 1..=NODES {
        let cn = client(n).await;
        // listShards: every gateway, as config.shards.
        let ls = admin(&cn, doc! {"listShards": 1}).await.unwrap();
        let shards: Vec<String> = ls
            .get_array("shards")
            .unwrap()
            .iter()
            .map(|s| s.as_document().unwrap().get_str("_id").unwrap().to_owned())
            .collect();
        assert_eq!(
            shards.len(),
            usize::try_from(NODES).unwrap(),
            "gw{n}: listShards {ls}"
        );
        let b = admin(&cn, doc! {"balancerStatus": 1}).await.unwrap();
        assert_eq!(b.get_str("mode").unwrap(), "off", "gw{n}: {b}");
        let g = admin(&cn, doc! {"isdbgrid": 1}).await.unwrap();
        assert_eq!(g.get_i32("isdbgrid").unwrap(), 1, "gw{n}: {g}");
        let h = admin(&cn, doc! {"hello": 1}).await.unwrap();
        assert_eq!(h.get_str("msg").unwrap(), "isdbgrid", "gw{n}: {h}");
        let cfg = cn.database("config");
        // config.collections: the collection, its key taken as hashed.
        let cl = cfg
            .run_command(doc! {"find": "collections", "filter": {"_id": format!("{db}.p")}})
            .await
            .unwrap();
        let first = cl
            .get_document("cursor")
            .unwrap()
            .get_array("firstBatch")
            .unwrap();
        assert_eq!(first.len(), 1, "gw{n}: {cl}");
        let rec = first[0].as_document().unwrap();
        assert_eq!(
            rec.get_document("key").unwrap(),
            &doc! {"_id": "hashed"},
            "gw{n}"
        );
        let uuid = rec.get("uuid").unwrap().clone();
        // config.chunks: three, MinKey to MaxKey, rising, each on a shard.
        let ch = cfg
            .run_command(doc! {"find": "chunks", "filter": {"uuid": uuid}, "sort": {"min": 1}})
            .await
            .unwrap();
        let chunks = ch
            .get_document("cursor")
            .unwrap()
            .get_array("firstBatch")
            .unwrap();
        assert_eq!(chunks.len(), 3, "gw{n}: {ch}");
        let mins: Vec<Bson> = chunks
            .iter()
            .map(|x| {
                x.as_document()
                    .unwrap()
                    .get_document("min")
                    .unwrap()
                    .get("_id")
                    .unwrap()
                    .clone()
            })
            .collect();
        assert_eq!(mins[0], Bson::MinKey, "gw{n}: {mins:?}");
        let last = chunks[2].as_document().unwrap();
        assert_eq!(
            last.get_document("max").unwrap().get("_id"),
            Some(&Bson::MaxKey),
            "gw{n}"
        );
        let (Bson::Int64(a), Bson::Int64(b)) = (&mins[1], &mins[2]) else {
            panic!("gw{n}: bounds {mins:?}")
        };
        assert!(a < b, "gw{n}: bounds rise {mins:?}");
        for x in chunks {
            let s = x.as_document().unwrap().get_str("shard").unwrap();
            assert!(
                shards.iter().any(|y| y == s),
                "gw{n}: chunk on {s}, shards {shards:?}"
            );
        }
        // $shardedDataDistribution: the collection's documents.
        let dd = cn
            .database("admin")
            .run_command(doc! {"aggregate": 1, "pipeline": [{"$shardedDataDistribution": {}}, {"$match": {"ns": format!("{db}.p")}}], "cursor": {}})
            .await
            .unwrap();
        let rows = dd
            .get_document("cursor")
            .unwrap()
            .get_array("firstBatch")
            .unwrap();
        assert_eq!(rows.len(), 1, "gw{n}: {dd}");
        let owned: i64 = rows[0]
            .as_document()
            .unwrap()
            .get_array("shards")
            .unwrap()
            .iter()
            .map(|s| {
                s.as_document()
                    .unwrap()
                    .get_i64("numOwnedDocuments")
                    .unwrap()
            })
            .sum();
        assert!((390..=400).contains(&owned), "gw{n}: owned {owned}: {dd}");
        // What else sh.status() reads answers (empty is fine).
        for (cmd, what) in [
            (
                doc! {"find": "version", "filter": {}, "limit": 1},
                "version",
            ),
            (
                doc! {"find": "shards", "filter": {}, "sort": {"_id": 1}},
                "shards",
            ),
            (
                doc! {"find": "mongos", "filter": {}, "sort": {"ping": -1}, "limit": 1},
                "mongos",
            ),
            (
                doc! {"find": "settings", "filter": {"_id": "balancer"}, "limit": 1},
                "settings",
            ),
            (
                doc! {"find": "databases", "filter": {}, "sort": {"_id": 1}},
                "databases",
            ),
            (
                doc! {"find": "tags", "filter": {"ns": format!("{db}.p")}, "sort": {"min": 1}},
                "tags",
            ),
            (
                doc! {"find": "locks", "filter": {"state": {"$eq": 2}}},
                "locks",
            ),
            (
                doc! {"find": "actionlog", "filter": {"what": "balancer.round"}, "sort": {"time": -1}, "limit": 5},
                "actionlog",
            ),
            (
                doc! {"aggregate": "changelog", "pipeline": [{"$match": {"what": "moveChunk.from"}}, {"$group": {"_id": "$details.errmsg", "count": {"$sum": 1}}}], "cursor": {}},
                "changelog",
            ),
            (
                doc! {"aggregate": "mongos", "pipeline": [{"$group": {"_id": "$mongoVersion", "num": {"$sum": 1}}}], "cursor": {}},
                "mongos agg",
            ),
            (
                doc! {"aggregate": "chunks", "pipeline": [{"$group": {"_id": "$shard", "cnt": {"$sum": 1}}}], "cursor": {}},
                "chunks agg",
            ),
        ] {
            let r = cfg.run_command(cmd).await;
            assert!(r.is_ok(), "gw{n}: {what}: {r:?}");
        }
        let dbs = cfg
            .run_command(doc! {"find": "databases", "filter": {"_id": db}})
            .await
            .unwrap();
        let d = dbs
            .get_document("cursor")
            .unwrap()
            .get_array("firstBatch")
            .unwrap();
        assert_eq!(d.len(), 1, "gw{n}: {dbs}");
        assert!(
            shards
                .iter()
                .any(|s| s == d[0].as_document().unwrap().get_str("primary").unwrap()),
            "gw{n}: {dbs}"
        );
    }
    // config is read-only.
    let e = cfg
        .collection::<Document>("settings")
        .insert_one(doc! {"_id": "balancer", "stopped": true})
        .await
        .expect_err("a write to config");
    assert_eq!(code_of(&e), 13, "{e:?}");
    c.database(db).drop().await.unwrap();
}

/// 4. `dropDatabase` right after `shardCollection`, while the spread shard
/// leaders move (SE2401): ok every time, as a `mongos` answers it through a
/// migration or a shard's step-down, and nothing of the database is left.
#[tokio::test]
#[ignore = "needs the live stack (see the module's doc)"]
async fn ms_4_drop_database_while_shard_leaders_move() {
    let c = client(1).await;
    for i in 0..6u64 {
        let db = format!("m15drop{i}");
        let _ = c.database(&db).drop().await;
        c.database(&db)
            .collection::<Document>("p")
            .insert_many(docs(0, 400))
            .await
            .unwrap();
        admin(
            &c,
            doc! {"shardCollection": format!("{db}.p"), "key": {"_id": "hashed"}, "numInitialChunks": 3},
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(400 * i)).await;
        let t0 = Instant::now();
        let r = c.database(&db).drop().await;
        println!(
            "ms4: {db}: dropDatabase {}ms after shardCollection: {} in {} ms",
            400 * i,
            r.as_ref()
                .map_or_else(|e| format!("code {}", code_of(e)), |()| "ok".to_owned()),
            t0.elapsed().as_millis()
        );
        r.unwrap_or_else(|e| panic!("dropDatabase {db}: {e}"));
        let names = c.database(&db).list_collection_names().await.unwrap();
        assert!(names.is_empty(), "{db}: {names:?}");
    }
}

/// `$shardedDataDistribution` read on every gateway at once after each
/// `shardCollection`, while the new shard units' leaders spread: each
/// answer holds every document, or the command fails; never a count of 0
/// (SE2404). `MS5_ROUNDS` collections (default 6), each read for `MS5_WATCH_MS`
/// (default 3,000).
#[tokio::test]
#[ignore = "needs the live stack (see the module's doc)"]
async fn ms_5_data_distribution_right_after_shard_collection() {
    let rounds: u32 = std::env::var("MS5_ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(6);
    let watch_ms: u64 = std::env::var("MS5_WATCH_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3000);
    let mut reads = 0u32;
    let c = client(1).await;
    let mut cs = Vec::new();
    for n in 1..=NODES {
        cs.push(client(n).await);
    }
    let mut bad = Vec::new();
    let mut errors = 0u32;
    for k in 0..rounds {
        let db = format!("m15dd5x{k}");
        let _ = c.database(&db).drop().await;
        c.database(&db)
            .collection::<Document>("p")
            .insert_many(docs(0, 400))
            .await
            .unwrap();
        admin(
            &c,
            doc! {"shardCollection": format!("{db}.p"), "key": {"_id": "hashed"}, "numInitialChunks": 3},
        )
        .await
        .unwrap();
        // Every gateway at once, again and again while the new units'
        // leaders spread.
        let watch = std::time::Instant::now();
        while watch.elapsed() < std::time::Duration::from_millis(watch_ms) {
            let asks = cs.iter().map(|cn| {
                let ns = format!("{db}.p");
                async move {
                    cn.database("admin")
                        .run_command(doc! {"aggregate": 1, "pipeline": [{"$shardedDataDistribution": {}}, {"$match": {"ns": ns}}], "cursor": {}})
                        .await
                }
            });
            for (n, r) in futures::future::join_all(asks)
                .await
                .into_iter()
                .enumerate()
            {
                let n = n + 1;
                let dd = match r {
                    Ok(dd) => dd,
                    Err(e) => {
                        // A failed read is a correct answer; a wrong count isn't.
                        println!("ms5: round {k} gw{n}: error {}: {e}", code_of(&e));
                        errors += 1;
                        continue;
                    }
                };
                let rows = dd
                    .get_document("cursor")
                    .unwrap()
                    .get_array("firstBatch")
                    .unwrap();
                let owned: i64 = rows
                    .iter()
                    .flat_map(|r| r.as_document().unwrap().get_array("shards").unwrap())
                    .map(|s| {
                        s.as_document()
                            .unwrap()
                            .get_i64("numOwnedDocuments")
                            .unwrap()
                    })
                    .sum();
                if rows.len() != 1 || !(390..=400).contains(&owned) {
                    println!("ms5: round {k} gw{n}: owned {owned}: {dd}");
                    bad.push((k, n, owned));
                }
            }
            reads += 1;
        }
        c.database(&db).drop().await.unwrap();
    }
    println!(
        "ms5: {rounds} rounds, {reads} reads of 3 gateways, {} wrong answers, {errors} errors",
        bad.len()
    );
    assert!(bad.is_empty(), "wrong counts (round, gw, owned): {bad:?}");
}
