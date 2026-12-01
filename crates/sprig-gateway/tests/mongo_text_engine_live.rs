//! MongoDB `text` indexes and `$text` on collections stored on the engine
//! (P1-15, SE1063–SE1064), live, compared with a reference MongoDB.
//!
//! The same collection and text index (weights `title: 10`, `body: 1`) on
//! both servers; for each `$search` string the matching `_id`s and their
//! `textScore`s (rounded) must be equal: words, stemming (`run` finds
//! `running`), stop words, case and diacritics folded, `"phrases"`,
//! `-negations`, nested paths and arrays. Then, on SprigDB alone: `count`,
//! `aggregate` with a first `$match` and `{$meta: "textScore"}` sort and
//! projection, a filter beside `$text`, a write found by the next search,
//! `listIndexes`, 85 for a second text index, 27 without one, and
//! `dropIndexes` by name; Atlas search indexes: `createSearchIndexes`,
//! `$search`, `$searchMeta` (count, a number facet), `$listSearchIndexes`,
//! `dropSearchIndex` (SE1065).
//!
//! ```sh
//! export SPRIG_TEST_MTEXT_SPRIG='mongodb://acme.app:pw@127.0.0.1:45104/?authSource=admin&directConnection=true'
//! export SPRIG_TEST_MTEXT_REF='mongodb://127.0.0.1:45903/?directConnection=true'   # optional
//! cargo test -p sprig-gateway --test mongo_text_engine_live -- --ignored --nocapture
//! ```
//!
//! Database `mtext_live`, dropped afterwards.

#![allow(
    clippy::unwrap_used,
    missing_docs,
    clippy::too_many_lines,
    clippy::many_single_char_names
)]

use std::collections::BTreeMap;

use futures::TryStreamExt;
use mongodb::bson::{Bson, Document, doc};

const DB: &str = "mtext_live";

fn var(k: &str) -> Option<String> {
    std::env::var(k).ok().filter(|v| !v.is_empty())
}

fn corpus() -> Vec<Document> {
    let rows: [(&str, &str, Bson); 16] = [
        (
            "Red running shoes",
            "Fast shoes for running on roads",
            Bson::Null,
        ),
        (
            "Blue walking shoe",
            "A comfortable shoe for long walks",
            Bson::Null,
        ),
        ("Trail run", "He runs the trail every morning", Bson::Null),
        ("The café guide", "Coffee and cake in the café", Bson::Null),
        ("Cafe racer", "A motorcycle, not a coffee place", Bson::Null),
        ("Shoe shoe shoe", "shoe", Bson::Null),
        ("Runner's diary", "running and runners and runs", Bson::Null),
        (
            "Nothing here",
            "Completely unrelated words only",
            Bson::Null,
        ),
        (
            "Red apple",
            "The red apple fell far from the tree",
            Bson::Null,
        ),
        (
            "Green apple pie",
            "Baked with red and green apples",
            Bson::Null,
        ),
        ("THE BIG SHOE", "UPPER CASE TEXT ABOUT A SHOE", Bson::Null),
        (
            "Tagged",
            "tags in an array",
            Bson::Array(vec!["trail".into(), "shoe".into()]),
        ),
        (
            "Nested",
            "a document inside",
            Bson::Document(doc! {"note": "running late"}),
        ),
        ("Numbers 42", "no words to find 7", Bson::Int32(7)),
        ("running shoe", "running shoe", Bson::Null),
        ("Shoe running", "shoe running", Bson::Null),
    ];
    rows.into_iter()
        .enumerate()
        .map(|(i, (t, b, extra))| {
            let mut d = doc! {"_id": i32::try_from(i).unwrap() + 1, "title": t, "body": b, "n": i32::try_from(i).unwrap() % 3};
            match extra {
                Bson::Array(a) => {
                    d.insert("tags", a);
                }
                Bson::Document(x) => {
                    d.insert("meta", x);
                }
                Bson::Int32(n) => {
                    d.insert("title", Bson::Int32(n));
                }
                _ => {}
            }
            d
        })
        .collect()
}

const SEARCHES: &[&str] = &[
    "running",
    "run",
    "RUNS",
    "shoes",
    "shoe",
    "\"running shoe\"",
    "\"shoe running\"",
    "red -apple",
    "-red shoe",
    "apple \"green apple\"",
    "cafe",
    "café",
    "the",
    "trail",
    "late",
    "coffee cake",
    "motorcycle -coffee",
    "zebra",
];

async fn client(uri: &str) -> mongodb::Client {
    mongodb::Client::with_uri_str(uri).await.unwrap()
}

async fn setup(c: &mongodb::Client) -> mongodb::Collection<Document> {
    let db = c.database(DB);
    let _ = db.drop().await;
    let coll = db.collection::<Document>("items");
    coll.insert_many(corpus()).await.unwrap();
    db.run_command(doc! {"createIndexes": "items", "indexes": [{
        "key": {"title": "text", "body": "text", "tags": "text", "meta.note": "text"},
        "name": "items_text",
        "weights": {"title": 10, "body": 1}
    }]})
    .await
    .unwrap();
    coll
}

/// `_id` -> textScore (rounded to 1e-4) of `$search` `s`.
async fn scores(
    coll: &mongodb::Collection<Document>,
    s: &str,
) -> Result<BTreeMap<i32, i64>, String> {
    let cur = coll
        .find(doc! {"$text": {"$search": s}})
        .projection(doc! {"score": {"$meta": "textScore"}})
        .await
        .map_err(|e| e.to_string())?;
    let docs: Vec<Document> = cur.try_collect().await.map_err(|e| e.to_string())?;
    #[allow(clippy::cast_possible_truncation)]
    Ok(docs
        .iter()
        .map(|d| {
            (
                d.get_i32("_id").unwrap_or(-1),
                (d.get_f64("score").unwrap_or(-1.0) * 10_000.0).round() as i64,
            )
        })
        .collect())
}

#[ignore = "live: needs SPRIG_TEST_MTEXT_SPRIG; tools/live/README.md"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn text_indexes_on_engine_collections() {
    let Some(sprig) = var("SPRIG_TEST_MTEXT_SPRIG") else {
        panic!("live test run without its environment: set SPRIG_TEST_MTEXT_SPRIG");
    };
    let mut failed: Vec<String> = Vec::new();
    let mut ok = |what: &str, cond: bool, detail: String| {
        if cond {
            println!("ok   {what}: {detail}");
        } else {
            println!("FAIL {what}: {detail}");
            failed.push(format!("{what}: {detail}"));
        }
    };
    let sc = client(&sprig).await;
    let s = setup(&sc).await;
    let reference = match var("SPRIG_TEST_MTEXT_REF") {
        Some(r) => {
            let rc = client(&r).await;
            let v = rc
                .database("admin")
                .run_command(doc! {"buildInfo": 1})
                .await
                .ok()
                .and_then(|d| d.get_str("version").ok().map(str::to_owned))
                .unwrap_or_default();
            println!("reference MongoDB {v}");
            Some((rc.clone(), setup(&rc).await))
        }
        None => None,
    };
    let mut same = 0usize;
    for q in SEARCHES {
        let got = scores(&s, q).await;
        match &reference {
            Some((_, r)) => {
                let want = scores(r, q).await;
                let eq = got == want;
                same += usize::from(eq);
                ok(
                    &format!("$text '{q}' = reference"),
                    eq,
                    format!("sprig {got:?} reference {want:?}"),
                );
            }
            None => ok(&format!("$text '{q}'"), got.is_ok(), format!("{got:?}")),
        }
    }
    if reference.is_some() {
        println!(
            "$text: {same} of {} searches equal to the reference",
            SEARCHES.len()
        );
    }

    // count, aggregate, a filter beside $text, sort by score.
    let n = s
        .count_documents(doc! {"$text": {"$search": "shoe"}})
        .await
        .map_err(|e| e.to_string());
    let want = scores(&s, "shoe").await.map(|m| m.len() as u64);
    ok(
        "count_documents with $text",
        n.is_ok() && n.as_ref().ok() == want.as_ref().ok(),
        format!("{n:?} {want:?}"),
    );
    let agg: Result<Vec<Document>, String> = async {
        let c = s
            .aggregate(vec![
                doc! {"$match": {"$text": {"$search": "shoe running"}}},
                doc! {"$sort": {"score": {"$meta": "textScore"}, "_id": 1}},
                doc! {"$project": {"score": {"$meta": "textScore"}}},
                doc! {"$limit": 3},
            ])
            .await
            .map_err(|e| e.to_string())?;
        c.try_collect().await.map_err(|e| e.to_string())
    }
    .await;
    let desc = agg.as_ref().is_ok_and(|v| {
        v.len() == 3
            && v.windows(2).all(|w| {
                w[0].get_f64("score").unwrap_or(0.0) >= w[1].get_f64("score").unwrap_or(0.0)
            })
    });
    ok(
        "aggregate: first $match with $text, sorted by textScore",
        desc,
        format!("{agg:?}"),
    );
    let f = scores(&s, "shoe").await.unwrap_or_default();
    let filtered: Result<Vec<Document>, String> = async {
        let c = s
            .find(doc! {"$text": {"$search": "shoe"}, "n": 0})
            .sort(doc! {"score": {"$meta": "textScore"}})
            .projection(doc! {"score": {"$meta": "textScore"}})
            .await
            .map_err(|e| e.to_string())?;
        c.try_collect().await.map_err(|e| e.to_string())
    }
    .await;
    let want_ids: Vec<i32> = f.keys().copied().filter(|i| (i - 1) % 3 == 0).collect();
    let mut got_ids: Vec<i32> = filtered
        .as_ref()
        .map(|v| v.iter().map(|d| d.get_i32("_id").unwrap_or(-1)).collect())
        .unwrap_or_default();
    let sorted = filtered.as_ref().is_ok_and(|v| {
        v.windows(2)
            .all(|w| w[0].get_f64("score").unwrap_or(0.0) >= w[1].get_f64("score").unwrap_or(0.0))
    });
    got_ids.sort_unstable();
    ok(
        "a filter beside $text, sorted by score",
        got_ids == want_ids && sorted,
        format!("{got_ids:?} want {want_ids:?}"),
    );

    // A write is found by the next search; an update moves it.
    s.insert_one(doc! {"_id": 100, "title": "zebra stripes", "body": "x"})
        .await
        .unwrap();
    let z = scores(&s, "zebra").await;
    ok(
        "a write is found by the next $text",
        z.as_ref()
            .is_ok_and(|m| m.keys().copied().collect::<Vec<_>>() == [100]),
        format!("{z:?}"),
    );
    s.update_one(doc! {"_id": 100}, doc! {"$set": {"title": "okapi"}})
        .await
        .unwrap();
    let z = scores(&s, "zebra").await;
    ok(
        "an update moves it",
        z.as_ref().is_ok_and(BTreeMap::is_empty),
        format!("{z:?}"),
    );

    // Atlas search indexes: $search, $searchMeta count and facets (SE1065).
    let db = sc.database(DB);
    let r = db
        .run_command(doc! {"createSearchIndexes": "items", "indexes": [
            {"name": "default", "definition": {"mappings": {"dynamic": true}}},
            {"name": "facets", "definition": {"mappings": {"dynamic": false, "fields": {
                "title": {"type": "string"}, "body": {"type": "string"}, "n": {"type": "numberFacet"}}}}}
        ]})
        .await;
    ok(
        "createSearchIndexes type search",
        r.is_ok(),
        format!("{r:?}"),
    );
    // Words lowercased, no stemming: "shoe" in the title (not "shoes").
    let want: Vec<i32> = corpus()
        .iter()
        .filter(|d| {
            d.get_str("title").is_ok_and(|t| {
                t.to_lowercase()
                    .split(|c: char| !c.is_alphanumeric())
                    .any(|w| w == "shoe")
            })
        })
        .map(|d| d.get_i32("_id").unwrap())
        .collect();
    let got: Result<Vec<Document>, String> = async {
        let c = s
            .aggregate(vec![
                doc! {"$search": {"text": {"query": "shoe", "path": "title"}}},
                doc! {"$project": {"_id": 1, "score": {"$meta": "searchScore"}}},
            ])
            .await
            .map_err(|e| e.to_string())?;
        c.try_collect().await.map_err(|e| e.to_string())
    }
    .await;
    let mut ids: Vec<i32> = got
        .as_ref()
        .map(|v| v.iter().map(|d| d.get_i32("_id").unwrap_or(-1)).collect())
        .unwrap_or_default();
    let best_first = got.as_ref().is_ok_and(|v| {
        v.windows(2)
            .all(|w| w[0].get_f64("score").unwrap_or(0.0) >= w[1].get_f64("score").unwrap_or(0.0))
    });
    ids.sort_unstable();
    ok(
        "$search text on a path, best first",
        ids == want && best_first,
        format!("{got:?} want {want:?}"),
    );
    let meta: Result<Vec<Document>, String> = async {
        let c = s
            .aggregate(vec![doc! {"$searchMeta": {"index": "facets", "facet": {
            "operator": {"text": {"query": "shoe", "path": ["title", "body"]}},
            "facets": {"ns": {"type": "number", "path": "n", "boundaries": [0, 1, 3]}}}}}])
            .await
            .map_err(|e| e.to_string())?;
        c.try_collect().await.map_err(|e| e.to_string())
    }
    .await;
    ok(
        "$searchMeta count and number facet",
        meta.as_ref().is_ok_and(|v| {
            v.len() == 1
                && v[0]
                    .get_document("count")
                    .is_ok_and(|c| c.get_i64("lowerBound").is_ok_and(|n| n > 0))
                && v[0].get_document("facet").is_ok()
        }),
        format!("{meta:?}"),
    );
    let ls: Result<Vec<Document>, String> = async {
        let c = s
            .aggregate(vec![doc! {"$listSearchIndexes": {}}])
            .await
            .map_err(|e| e.to_string())?;
        c.try_collect().await.map_err(|e| e.to_string())
    }
    .await;
    ok(
        "$listSearchIndexes lists them",
        ls.as_ref().is_ok_and(|v| {
            v.iter()
                .filter(|d| d.get_str("type") == Ok("search"))
                .count()
                == 2
        }),
        format!("{ls:?}"),
    );
    let d = db
        .run_command(doc! {"dropSearchIndex": "items", "name": "facets"})
        .await;
    ok("dropSearchIndex", d.is_ok(), format!("{d:?}"));

    // listIndexes, a second text index, dropIndexes, no index.
    let li = db.run_command(doc! {"listIndexes": "items"}).await.unwrap();
    let batch = li
        .get_document("cursor")
        .unwrap()
        .get_array("firstBatch")
        .unwrap()
        .clone();
    let text = batch
        .iter()
        .filter_map(Bson::as_document)
        .find(|d| d.get_str("name") == Ok("items_text"));
    ok(
        "listIndexes shows the text index",
        text.is_some_and(|d| {
            d.get_document("key").ok() == Some(&doc! {"_fts": "text", "_ftsx": 1})
                && d.get_i32("textIndexVersion") == Ok(3)
        }),
        format!("{text:?}"),
    );
    let e = db
        .run_command(doc! {"createIndexes": "items", "indexes": [{"key": {"other": "text"}, "name": "other_text"}]})
        .await;
    ok(
        "a second text index: 85",
        e.as_ref().is_err_and(|e| {
            e.to_string().contains("85") || e.to_string().contains("IndexOptionsConflict")
        }),
        format!("{e:?}"),
    );
    db.run_command(doc! {"dropIndexes": "items", "index": "items_text"})
        .await
        .unwrap();
    let e = scores(&s, "shoe").await;
    ok(
        "no text index: 27",
        e.as_ref()
            .is_err_and(|e| e.contains("27") || e.contains("text index required")),
        format!("{e:?}"),
    );
    let _ = db.drop().await;
    if let Some((rc, _)) = reference {
        let _ = rc.database(DB).drop().await;
    }
    assert!(failed.is_empty(), "{} failed: {failed:#?}", failed.len());
}
