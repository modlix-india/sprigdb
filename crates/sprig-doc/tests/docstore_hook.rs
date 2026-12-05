//! The store's write hook (`CREATE VALIDATION ... ON <collection>`, ER-906):
//! every writer of a collection meets it, before the collection's own
//! validator, and `bypassDocumentValidation` doesn't skip it.

#![allow(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::doc_markdown,
    clippy::many_single_char_names
)]

#[path = "docstore_common/mod.rs"]
mod common;

use std::sync::{Arc, Mutex};

use bson::{Document, doc};
use common::{Bed, TENANT};
use sprig_doc::docstore::hook::{Checked, WriteHook};
use sprig_doc::docstore::{Coll, Name};
use sprig_proto_mongo::errors::MongoError;

/// Refuses a document of collection `d.v` whose `qty` is negative, and
/// records what it was asked: (`_id`, an update, the old `qty`).
#[derive(Debug, Default)]
struct QtyPositive {
    seen: Mutex<Vec<(i32, bool, Option<i32>)>>,
}

impl WriteHook for QtyPositive {
    fn check<'a>(
        &'a self,
        c: &'a Coll,
        old: Option<&'a Document>,
        new: &'a Document,
    ) -> Checked<'a> {
        Box::pin(async move {
            if c.meta.name != "v" {
                return Ok(());
            }
            self.seen.lock().unwrap().push((
                new.get_i32("_id").unwrap_or(-1),
                old.is_some(),
                old.and_then(|o| o.get_i32("qty").ok()),
            ));
            if new.get_i32("qty").is_ok_and(|q| q < 0) {
                return Err(MongoError::new(121, "qty must be positive").with_extra(
                    doc! {"errInfo": {"failingDocumentId": new.get("_id").cloned().unwrap_or(bson::Bson::Null),
                    "details": {"operatorName": "sprigValidation", "validationName": "qty_positive", "reason": "qty must be positive"}}},
                ));
            }
            Ok(())
        })
    }
}

fn bed() -> (Bed, Arc<QtyPositive>) {
    let b = Bed::mem();
    let h = Arc::new(QtyPositive::default());
    b.store.set_write_hook(Arc::clone(&h) as Arc<dyn WriteHook>);
    (b, h)
}

fn write_errors(r: &Document) -> Vec<(i32, i32, String)> {
    r.get_array("writeErrors")
        .map(|a| {
            a.iter()
                .map(|e| {
                    let e = e.as_document().unwrap();
                    (
                        e.get_i32("index").unwrap(),
                        e.get_i32("code").unwrap(),
                        e.get_str("errmsg").unwrap().to_owned(),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

async fn qtys(b: &Bed, coll: &str) -> Vec<(i32, i32)> {
    b.find_all("d", doc! {"find": coll, "sort": {"_id": 1}})
        .await
        .iter()
        .map(|d| {
            (
                d.get_i32("_id").unwrap(),
                d.get_i32("qty").unwrap_or(i32::MIN),
            )
        })
        .collect()
}

#[tokio::test]
async fn every_writer_meets_the_hook() {
    let (b, h) = bed();
    // Inserts: ordered stops at the refusal, unordered goes on.
    let r = b
        .run(
            "d",
            doc! {"insert": "v", "documents": [{"_id": 1, "qty": 1}, {"_id": 2, "qty": -1}, {"_id": 3, "qty": 3}]},
        )
        .await;
    assert_eq!(r.get_i32("n"), Ok(1), "{r}");
    assert_eq!(write_errors(&r), [(1, 121, "qty must be positive".into())]);
    let e = r.get_array("writeErrors").unwrap()[0]
        .as_document()
        .unwrap()
        .clone();
    let info = e.get_document("errInfo").unwrap();
    assert_eq!(info.get_i32("failingDocumentId"), Ok(2), "{e}");
    let r = b
        .run(
            "d",
            doc! {"insert": "v", "ordered": false, "documents": [{"_id": 4, "qty": -4}, {"_id": 5, "qty": 5}]},
        )
        .await;
    assert_eq!(r.get_i32("n"), Ok(1), "{r}");
    assert_eq!(write_errors(&r), [(0, 121, "qty must be positive".into())]);
    // bypassDocumentValidation bypasses only the collection's validator.
    let r = b
        .run(
            "d",
            doc! {"insert": "v", "documents": [{"_id": 6, "qty": -6}], "bypassDocumentValidation": true},
        )
        .await;
    assert_eq!(write_errors(&r).len(), 1, "{r}");
    // Updates, replacements and upserts see the old document.
    let r = b
        .run(
            "d",
            doc! {"update": "v", "updates": [{"q": {"_id": 1}, "u": {"$set": {"qty": -1}}}]},
        )
        .await;
    assert_eq!(write_errors(&r).len(), 1, "{r}");
    assert_eq!(h.seen.lock().unwrap().last(), Some(&(1, true, Some(1))));
    let r = b
        .run(
            "d",
            doc! {"update": "v", "updates": [{"q": {"_id": 1}, "u": {"qty": -2}}]},
        )
        .await;
    assert_eq!(write_errors(&r).len(), 1, "{r}");
    let r = b
        .run(
            "d",
            doc! {"update": "v", "updates": [{"q": {"_id": 9}, "u": {"$set": {"qty": -9}}, "upsert": true}]},
        )
        .await;
    assert_eq!(write_errors(&r).len(), 1, "{r}");
    assert_eq!(h.seen.lock().unwrap().last(), Some(&(9, false, None)));
    let r = b
        .run(
            "d",
            doc! {"update": "v", "updates": [{"q": {"_id": 1}, "u": {"$set": {"qty": 10}}}]},
        )
        .await;
    assert_eq!(r.get_i32("nModified"), Ok(1), "{r}");
    // findAndModify: the command fails with the refusal.
    let r = b
        .run(
            "d",
            doc! {"findAndModify": "v", "query": {"_id": 1}, "update": {"$inc": {"qty": -100}}},
        )
        .await;
    assert_eq!(r.get_i32("code"), Ok(121), "{r}");
    // As MongoDB words a refusal inside findAndModify.
    assert_eq!(
        r.get_str("errmsg"),
        Ok("Plan executor error during findAndModify :: caused by :: qty must be positive"),
        "{r}"
    );
    let r = b
        .run(
            "d",
            doc! {"findAndModify": "v", "query": {"_id": 8}, "update": {"$set": {"qty": -8}}, "upsert": true},
        )
        .await;
    assert_eq!(r.get_i32("code"), Ok(121), "{r}");
    // Deletes aren't checked.
    let r = b
        .run(
            "d",
            doc! {"delete": "v", "deletes": [{"q": {"_id": 5}, "limit": 1}]},
        )
        .await;
    assert_eq!(r.get_i32("n"), Ok(1), "{r}");
    assert_eq!(qtys(&b, "v").await, [(1, 10)]);
    // $merge and $out into the collection.
    b.run(
        "d",
        doc! {"insert": "src", "documents": [{"_id": 20, "qty": 20}, {"_id": 21, "qty": -21}]},
    )
    .await;
    let r = b
        .run(
            "d",
            doc! {"aggregate": "src", "pipeline": [{"$merge": {"into": "v"}}], "cursor": {}},
        )
        .await;
    assert_eq!(r.get_i32("code"), Ok(121), "{r}");
    let r = b
        .run(
            "d",
            doc! {"aggregate": "src", "pipeline": [{"$out": "v"}], "cursor": {}},
        )
        .await;
    assert_eq!(r.get_i32("code"), Ok(121), "{r}");
    // Neither wrote anything (each runs in one transaction).
    assert_eq!(qtys(&b, "v").await, [(1, 10)]);
    // Other collections aren't asked.
    let n = h.seen.lock().unwrap().len();
    b.run(
        "d",
        doc! {"insert": "w", "documents": [{"_id": 1, "qty": -1}]},
    )
    .await;
    assert_eq!(h.seen.lock().unwrap().len(), n);
}

#[tokio::test]
async fn the_hook_runs_before_the_collections_own_validator() {
    let (b, _) = bed();
    let r = b
        .run(
            "d",
            doc! {"create": "v", "validator": {"qty": {"$gte": 100}}, "validationAction": "warn"},
        )
        .await;
    assert_eq!(r.get_f64("ok"), Ok(1.0), "{r}");
    // Fails both: the hook's error.
    let r = b
        .run(
            "d",
            doc! {"insert": "v", "documents": [{"_id": 1, "qty": -1}]},
        )
        .await;
    assert_eq!(write_errors(&r), [(0, 121, "qty must be positive".into())]);
    // Passes the hook, fails the validator in warn mode: written.
    let r = b
        .run(
            "d",
            doc! {"insert": "v", "documents": [{"_id": 2, "qty": 5}]},
        )
        .await;
    assert_eq!(r.get_i32("n"), Ok(1), "{r}");
    b.run("d", doc! {"collMod": "v", "validationAction": "error"})
        .await;
    // Passes the hook, fails the validator: the validator's error.
    let r = b
        .run(
            "d",
            doc! {"insert": "v", "documents": [{"_id": 3, "qty": 5}]},
        )
        .await;
    let e = write_errors(&r);
    assert_eq!(e.len(), 1, "{r}");
    assert_eq!(e[0].2, "Document failed validation");
    let c = b.store.coll(TENANT, &Name::new("d", "v")).unwrap().unwrap();
    assert_eq!(c.meta.name, "v");
}
