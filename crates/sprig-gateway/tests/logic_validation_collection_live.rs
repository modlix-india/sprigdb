//! Validations on MongoDB collections through a live gateway (ER-906):
//! `CREATE VALIDATION v ON <collection>` in KIRun, JavaScript and Lua,
//! checked before each document is written by every MongoDB writer
//! (`insert`, `update` with replacements and upserts, `findAndModify`,
//! `bulkWrite`, `$merge`, `$out`) and by SQL writers of the collection, with
//! `bypassDocumentValidation`, beside the collection's own `validator`,
//! with reads of a table as the definer, refused writes, the budget and
//! `DROP VALIDATION`.
//!
//! Needs a gateway whose new databases are stored on the engine, and a
//! tenant user who may create databases and triggers:
//!
//! ```sh
//! export SPRIG_TEST_VALID_GATEWAY=127.0.0.1:61307        # MySQL protocol
//! export SPRIG_TEST_VALID_USER=e0sql.app SPRIG_TEST_VALID_PASSWORD=e0sql-app
//! export SPRIG_TEST_VALID_MONGO='mongodb://e0sql.app:e0sql-app@127.0.0.1:61304/?authSource=admin&directConnection=true'
//! cargo test -p sprig-gateway --test logic_validation_collection_live -- --ignored --nocapture
//! ```
//!
//! Works in the database `cvalid_live`, dropped afterwards.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::cast_precision_loss,
    clippy::many_single_char_names,
    missing_docs
)]

use std::time::Instant;

use mongodb::bson::{Bson, Document, doc};
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use sprig_testkit::skip;

const GATEWAY: &str = "SPRIG_TEST_VALID_GATEWAY";
const MONGO: &str = "SPRIG_TEST_VALID_MONGO";
const DB: &str = "cvalid_live";

fn user() -> String {
    std::env::var("SPRIG_TEST_VALID_USER").unwrap_or_else(|_| "acme.app".into())
}

fn password() -> String {
    std::env::var("SPRIG_TEST_VALID_PASSWORD").unwrap_or_else(|_| "sprig-dev-app".into())
}

async fn connect(test: &str) -> Option<(Conn, mongodb::Database)> {
    let Some(v) = skip::var(GATEWAY) else {
        skip::report_missing(GATEWAY, test);
        return None;
    };
    let Some(m) = skip::var(MONGO) else {
        skip::report_missing(MONGO, test);
        return None;
    };
    let urls = skip::urls(&v);
    let (host, port) = urls[0].rsplit_once(':').unwrap();
    let opts = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(user()))
        .pass(Some(password()))
        .prefer_socket(false)
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ));
    let c = Conn::new(opts).await.unwrap();
    let client = mongodb::Client::with_uri_str(&m).await.unwrap();
    Some((c, client.database(DB)))
}

/// A statement's error number and message (`Ok` with the notes' count).
async fn sql(c: &mut Conn, q: &str) -> Result<usize, (u16, String)> {
    match c.query_drop(q).await {
        Ok(()) => Ok(usize::from(c.get_warnings())),
        Err(mysql_async::Error::Server(e)) => Err((e.code, e.message)),
        Err(e) => panic!("{q}: {e}"),
    }
}

async fn notes(c: &mut Conn) -> String {
    c.query::<(String, u16, String), _>("SHOW WARNINGS")
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.2)
        .collect::<Vec<_>>()
        .join(" | ")
}

/// A command's reply, or its error code and message.
async fn cmd(db: &mongodb::Database, body: Document) -> Result<Document, (i32, String)> {
    db.run_command(body)
        .await
        .map_err(|e| match e.kind.as_ref() {
            mongodb::error::ErrorKind::Command(c) => (c.code, c.message.clone()),
            other => (-1, format!("{other:?}")),
        })
}

/// A write command's `writeErrors` as (index, code, errmsg).
fn write_errors(r: &Document) -> Vec<(i32, i32, String)> {
    r.get_array("writeErrors")
        .map(|a| {
            a.iter()
                .map(|e| {
                    let e = e.as_document().unwrap();
                    (
                        e.get_i32("index").unwrap_or(-1),
                        e.get_i32("code").unwrap_or(-1),
                        e.get_str("errmsg").unwrap_or_default().to_owned(),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

fn first_error(r: &Document) -> Option<Document> {
    r.get_array("writeErrors")
        .ok()
        .and_then(|a| a.first())
        .and_then(Bson::as_document)
        .cloned()
}

struct Checks {
    passed: usize,
    failed: Vec<String>,
}

impl Checks {
    fn check(&mut self, name: &str, ok: bool, detail: impl std::fmt::Display) {
        if ok {
            self.passed += 1;
            println!("ok   {name}");
        } else {
            println!("FAIL {name}: {detail}");
            self.failed.push(format!("{name}: {detail}"));
        }
    }

    /// A write command refused (one write error) with `code` and `msg`.
    fn refused(&mut self, name: &str, r: &Result<Document, (i32, String)>, code: i32, msg: &str) {
        let ok = match r {
            Ok(d) => write_errors(d)
                .first()
                .is_some_and(|e| e.1 == code && e.2.contains(msg)),
            Err((c, m)) => *c == code && m.contains(msg),
        };
        self.check(name, ok, format!("{r:?}"));
    }

    /// A write command that wrote `n` and refused nothing.
    fn wrote(&mut self, name: &str, r: &Result<Document, (i32, String)>, n: i32) {
        let ok = matches!(r, Ok(d) if write_errors(d).is_empty() && d.get_i32("n") == Ok(n));
        self.check(name, ok, format!("{r:?}"));
    }
}

const QTY_RULE: &str = r#"{"namespace": "Test", "name": "QtyPositive",
 "parameters": {"qty": {"parameterName": "qty", "schema": {"type": ["INTEGER"]}}},
 "events": {"output": {"name": "output", "parameters": {}},
            "reject": {"name": "reject", "parameters": {"message": {"type": ["STRING"]}}}},
 "steps": {
  "bad": {"statementName": "bad", "namespace": "System", "name": "If",
    "parameterMap": {"condition": {"c": {"type": "EXPRESSION", "expression": "Arguments.qty <= 0"}}}},
  "no": {"statementName": "no", "namespace": "System", "name": "GenerateEvent",
    "executeIftrue": {"Steps.bad.true": true},
    "parameterMap": {"eventName": {"e": {"type": "VALUE", "value": "reject"}},
      "results": {"r": {"type": "VALUE", "value": {"name": "message", "value": {"isExpression": false, "value": "qty must be positive"}}}}}}}}"#;

const STOCK_JS: &str = "export default function (row, old) {
  if (row.product_id === undefined || row.product_id === null) return;
  const p = db.sqlOne('SELECT stock FROM products WHERE id = ?', [row.product_id]);
  if (p === null) sprig.reject('unknown product ' + row.product_id);
  if (row.qty > p.stock) sprig.reject('only ' + p.stock + ' left');
  if (old !== null && old.status === 'shipped' && row.qty !== old.qty)
    sprig.reject(\"a shipped order's qty can't change\");
}";

const NOTE_LUA: &str = "return function (ctx)
  local row = ctx.row
  if row.note ~= nil and row.note ~= sprig.null and #row.note > 10 then
    sprig.reject('note is too long')
  end
end";

#[ignore = "live: needs SPRIG_TEST_VALID_GATEWAY, SPRIG_TEST_VALID_MONGO, SPRIG_TEST_VALID_USER, SPRIG_TEST_VALID_PASSWORD; tools/live/README.md"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn validations_on_collections() {
    let Some((mut c, m)) = connect("validations_on_collections").await else {
        panic!("live test run without its environment: see tools/live/README.md");
    };
    let mut ck = Checks {
        passed: 0,
        failed: Vec::new(),
    };
    let _ = sql(&mut c, &format!("DROP DATABASE IF EXISTS {DB}")).await;
    let _ = m.drop().await;
    sql(&mut c, &format!("CREATE DATABASE {DB}")).await.unwrap();
    sql(&mut c, &format!("USE {DB}")).await.unwrap();
    sql(
        &mut c,
        "CREATE TABLE products (id INT PRIMARY KEY, stock INT)",
    )
    .await
    .unwrap();
    sql(&mut c, "INSERT INTO products VALUES (1, 5), (2, 50)")
        .await
        .unwrap();
    for coll in ["orders", "plain", "src", "ins_only", "timed"] {
        cmd(&m, doc! {"create": coll}).await.unwrap();
    }

    // ---- deploy ----------------------------------------------------------
    let r = sql(
        &mut c,
        "CREATE VALIDATION v_missing ON nosuch FOR INSERT, UPDATE LANGUAGE javascript AS 'return;'",
    )
    .await;
    ck.check(
        "a name that is no table and no collection: 1146",
        matches!(&r, Err((1146, _))),
        format!("{r:?}"),
    );
    let r = sql(
        &mut c,
        &format!(
            "CREATE VALIDATION v_qty ON orders FOR INSERT, UPDATE LANGUAGE kirun AS '{QTY_RULE}'"
        ),
    )
    .await;
    let n = notes(&mut c).await;
    ck.check(
        "CREATE VALIDATION on a collection (KIRun)",
        r.is_ok() && n.contains("on collection cvalid_live.orders"),
        format!("{r:?} {n}"),
    );
    let r = sql(
        &mut c,
        &format!(
            "CREATE VALIDATION v_qty ON orders FOR INSERT, UPDATE LANGUAGE kirun AS '{QTY_RULE}'"
        ),
    )
    .await;
    ck.check(
        "again without OR REPLACE: 1304",
        matches!(&r, Err((1304, _))),
        format!("{r:?}"),
    );

    // ---- MongoDB writers -------------------------------------------------
    let r = cmd(
        &m,
        doc! {"insert": "orders", "documents": [{"_id": 1, "qty": 5}]},
    )
    .await;
    ck.wrote("insert: a valid document", &r, 1);
    let r = cmd(
        &m,
        doc! {"insert": "orders", "documents": [{"_id": 2, "qty": 0}]},
    )
    .await;
    ck.refused(
        "insert: refused with 121 and the message",
        &r,
        121,
        "qty must be positive",
    );
    let e = r.as_ref().ok().and_then(first_error).unwrap_or_default();
    let info = e.get_document("errInfo").cloned().unwrap_or_default();
    ck.check(
        "insert: errInfo names the document and the validation",
        e.get_str("errmsg") == Ok("qty must be positive")
            && info.get_i32("failingDocumentId") == Ok(2)
            && info.get_document("details").ok()
                == Some(&doc! {"operatorName": "sprigValidation", "validationName": "v_qty", "reason": "qty must be positive"}),
        format!("{e}"),
    );
    let r = cmd(
        &m,
        doc! {"insert": "orders", "documents": [{"_id": 3, "qty": 3}, {"_id": 4, "qty": -4}, {"_id": 5, "qty": 5}]},
    )
    .await;
    ck.check(
        "insert, ordered: stops at the refused document",
        matches!(&r, Ok(d) if d.get_i32("n") == Ok(1) && write_errors(d) == [(1, 121, "qty must be positive".to_owned())]),
        format!("{r:?}"),
    );
    let r = cmd(
        &m,
        doc! {"insert": "orders", "ordered": false, "documents": [{"_id": 6, "qty": -6}, {"_id": 7, "qty": 7}]},
    )
    .await;
    ck.check(
        "insert, unordered: goes on after the refused document",
        matches!(&r, Ok(d) if d.get_i32("n") == Ok(1) && write_errors(d).len() == 1),
        format!("{r:?}"),
    );
    let r = cmd(
        &m,
        doc! {"insert": "orders", "documents": [{"_id": 8, "qty": -8}], "bypassDocumentValidation": true},
    )
    .await;
    ck.refused(
        "bypassDocumentValidation doesn't skip it",
        &r,
        121,
        "qty must be positive",
    );
    let r = cmd(
        &m,
        doc! {"update": "orders", "updates": [{"q": {"_id": 1}, "u": {"$set": {"qty": -1}}}]},
    )
    .await;
    ck.refused("update: refused", &r, 121, "qty must be positive");
    let r = cmd(
        &m,
        doc! {"update": "orders", "updates": [{"q": {"_id": 1}, "u": {"qty": 0}}]},
    )
    .await;
    ck.refused("replacement: refused", &r, 121, "qty must be positive");
    let r = cmd(
        &m,
        doc! {"update": "orders", "updates": [{"q": {"_id": 9}, "u": {"$set": {"qty": -9}}, "upsert": true}]},
    )
    .await;
    ck.refused(
        "upsert: refused as an insert",
        &r,
        121,
        "qty must be positive",
    );
    let r = cmd(
        &m,
        doc! {"update": "orders", "updates": [{"q": {"_id": 1}, "u": {"$set": {"qty": 11}}}]},
    )
    .await;
    ck.check(
        "update: a valid change",
        matches!(&r, Ok(d) if d.get_i32("nModified") == Ok(1)),
        format!("{r:?}"),
    );
    let r = cmd(
        &m,
        doc! {"findAndModify": "orders", "query": {"_id": 1}, "update": {"$inc": {"qty": -100}}},
    )
    .await;
    ck.refused("findAndModify: refused", &r, 121, "qty must be positive");
    let r = cmd(
        &m,
        doc! {"findAndModify": "orders", "query": {"_id": 10}, "update": {"$set": {"qty": -10}}, "upsert": true},
    )
    .await;
    ck.refused(
        "findAndModify upsert: refused",
        &r,
        121,
        "qty must be positive",
    );
    let r = m
        .client()
        .database("admin")
        .run_command(doc! {"bulkWrite": 1, "ops": [
            {"insert": 0, "document": {"_id": 11, "qty": 11}},
            {"insert": 0, "document": {"_id": 12, "qty": -12}},
        ], "nsInfo": [{"ns": format!("{DB}.orders")}], "ordered": false})
        .await;
    let bulk_ok = match &r {
        Ok(d) => {
            let cur = d
                .get_document("cursor")
                .and_then(|x| x.get_array("firstBatch"))
                .cloned()
                .unwrap_or_default();
            d.get_i32("nInserted") == Ok(1)
                && cur.iter().filter_map(Bson::as_document).any(|e| {
                    e.get_i32("code") == Ok(121)
                        && e.get_str("errmsg") == Ok("qty must be positive")
                })
        }
        Err(_) => false,
    };
    ck.check("bulkWrite: the refused op only", bulk_ok, format!("{r:?}"));
    cmd(
        &m,
        doc! {"insert": "src", "documents": [{"_id": 20, "qty": 20}, {"_id": 21, "qty": -21}]},
    )
    .await
    .unwrap();
    let r = cmd(
        &m,
        doc! {"aggregate": "src", "pipeline": [{"$merge": {"into": "orders"}}], "cursor": {}},
    )
    .await;
    ck.refused(
        "$merge into the collection: refused",
        &r,
        121,
        "qty must be positive",
    );
    let r = cmd(
        &m,
        doc! {"aggregate": "src", "pipeline": [{"$out": "orders"}], "cursor": {}},
    )
    .await;
    ck.refused(
        "$out into the collection: refused",
        &r,
        121,
        "qty must be positive",
    );
    let r = cmd(
        &m,
        doc! {"delete": "orders", "deletes": [{"q": {"_id": 7}, "limit": 1}]},
    )
    .await;
    ck.check(
        "deletes aren't checked",
        matches!(&r, Ok(d) if d.get_i32("n") == Ok(1)),
        format!("{r:?}"),
    );
    let ids: Vec<i32> = cmd(&m, doc! {"find": "orders", "sort": {"_id": 1}})
        .await
        .unwrap()
        .get_document("cursor")
        .unwrap()
        .get_array("firstBatch")
        .unwrap()
        .iter()
        .map(|d| d.as_document().unwrap().get_i32("_id").unwrap())
        .collect();
    ck.check(
        "only valid documents were written",
        ids == [1, 3, 11],
        format!("{ids:?}"),
    );

    // ---- SQL writers of the collection ------------------------------------
    let r = sql(
        &mut c,
        r#"INSERT INTO orders (doc) VALUES ('{"_id": 30, "qty": -1}')"#,
    )
    .await;
    ck.check(
        "SQL INSERT into the collection: 39863 with the message",
        matches!(&r, Err((39863, m)) if m.contains("qty must be positive")),
        format!("{r:?}"),
    );
    let r = sql(
        &mut c,
        "UPDATE orders SET doc = JSON_SET(doc, '$.qty', -5) WHERE _id = '1'",
    )
    .await;
    ck.check(
        "SQL UPDATE of the collection: 39863",
        matches!(&r, Err((39863, _))),
        format!("{r:?}"),
    );
    let r = sql(
        &mut c,
        r#"INSERT INTO orders (doc) VALUES ('{"_id": 31, "qty": 31}')"#,
    )
    .await;
    ck.check("SQL INSERT: a valid document", r.is_ok(), format!("{r:?}"));

    // ---- a JavaScript validation reading a table as its definer -----------
    let r = sql(
        &mut c,
        &format!("CREATE VALIDATION v_stock ON orders FOR INSERT, UPDATE LANGUAGE javascript AS $${STOCK_JS}$$"),
    )
    .await;
    ck.check(
        "CREATE VALIDATION (JavaScript, reads a table)",
        r.is_ok(),
        format!("{r:?}"),
    );
    let r = cmd(
        &m,
        doc! {"insert": "orders", "documents": [{"_id": 40, "qty": 2, "product_id": 1}]},
    )
    .await;
    ck.wrote("JavaScript: within stock", &r, 1);
    let r = cmd(
        &m,
        doc! {"insert": "orders", "documents": [{"_id": 41, "qty": 9, "product_id": 1}]},
    )
    .await;
    ck.refused(
        "JavaScript: over stock, read as the definer",
        &r,
        121,
        "only 5 left",
    );
    let r = cmd(
        &m,
        doc! {"insert": "orders", "documents": [{"_id": 42, "qty": 0, "product_id": 1}]},
    )
    .await;
    ck.refused(
        "validations run in creation order (v_qty first)",
        &r,
        121,
        "qty must be positive",
    );
    let r = cmd(
        &m,
        doc! {"insert": "orders", "documents": [{"_id": 43, "qty": 1, "product_id": 99}]},
    )
    .await;
    ck.refused(
        "JavaScript: an unknown product",
        &r,
        121,
        "unknown product 99",
    );
    cmd(
        &m,
        doc! {"update": "orders", "updates": [{"q": {"_id": 40}, "u": {"$set": {"status": "shipped"}}}]},
    )
    .await
    .unwrap();
    let r = cmd(
        &m,
        doc! {"update": "orders", "updates": [{"q": {"_id": 40}, "u": {"$set": {"qty": 3}}}]},
    )
    .await;
    ck.refused(
        "JavaScript: the old document",
        &r,
        121,
        "a shipped order's qty can't change",
    );

    // ---- a table's validation, written from the MongoDB port ---------------
    let r = sql(&mut c, "CREATE TABLE t_tab (id INT PRIMARY KEY, qty INT)").await;
    ck.check("CREATE TABLE t_tab", r.is_ok(), format!("{r:?}"));
    let r = sql(
        &mut c,
        &format!(
            "CREATE VALIDATION v_tab ON t_tab FOR INSERT, UPDATE LANGUAGE kirun AS '{QTY_RULE}'"
        ),
    )
    .await;
    ck.check("CREATE VALIDATION on a table", r.is_ok(), format!("{r:?}"));
    let r = cmd(
        &m,
        doc! {"insert": "t_tab", "documents": [{"id": 1, "qty": 0}]},
    )
    .await;
    ck.refused(
        "MongoDB insert into a table: its validation's 121 and message",
        &r,
        121,
        "qty must be positive",
    );
    let r = cmd(
        &m,
        doc! {"insert": "t_tab", "documents": [{"id": 2, "qty": 2}]},
    )
    .await;
    ck.wrote("MongoDB insert into a table: a valid row", &r, 1);
    let r = sql(&mut c, "DROP VALIDATION v_tab").await;
    ck.check("DROP VALIDATION v_tab", r.is_ok(), format!("{r:?}"));

    // ---- refused writes, errors and the budget ----------------------------
    let r = sql(
        &mut c,
        "CREATE VALIDATION v_writes ON plain FOR INSERT, UPDATE LANGUAGE javascript AS $$
           if (row._id === 1) db.exec('DELETE FROM products');
           if (row._id === 2) { while (true) {} }
           if (row._id === 3) throw new Error('three');
         $$",
    )
    .await;
    ck.check(
        "CREATE VALIDATION (JavaScript, errors)",
        r.is_ok(),
        format!("{r:?}"),
    );
    let r = cmd(&m, doc! {"insert": "plain", "documents": [{"_id": 1}]}).await;
    ck.refused(
        "a validation's write: 39862",
        &r,
        39862,
        "may only read data",
    );
    let r = cmd(&m, doc! {"insert": "plain", "documents": [{"_id": 2}]}).await;
    ck.refused("the budget: 39864", &r, 39864, "logic.validation_budget_ms");
    let r = cmd(&m, doc! {"insert": "plain", "documents": [{"_id": 3}]}).await;
    ck.refused("a thrown error: 39865", &r, 39865, "three");
    let stock: Vec<i32> = c
        .query("SELECT stock FROM products ORDER BY id")
        .await
        .unwrap();
    ck.check(
        "nothing was written by the code",
        stock == [5, 50],
        format!("{stock:?}"),
    );
    let r = sql(&mut c, "DROP VALIDATION v_writes").await;
    ck.check("DROP VALIDATION v_writes", r.is_ok(), format!("{r:?}"));

    // ---- Lua, FOR INSERT only ----------------------------------------------
    let r = sql(
        &mut c,
        &format!("CREATE VALIDATION v_note ON ins_only FOR INSERT LANGUAGE lua AS $${NOTE_LUA}$$"),
    )
    .await;
    ck.check(
        "CREATE VALIDATION (Lua, FOR INSERT)",
        r.is_ok(),
        format!("{r:?}"),
    );
    let r = cmd(
        &m,
        doc! {"insert": "ins_only", "documents": [{"_id": 1, "note": "a very long note"}]},
    )
    .await;
    ck.refused("Lua: refused", &r, 121, "note is too long");
    cmd(
        &m,
        doc! {"insert": "ins_only", "documents": [{"_id": 2, "note": "short"}]},
    )
    .await
    .unwrap();
    let r = cmd(
        &m,
        doc! {"update": "ins_only", "updates": [{"q": {"_id": 2}, "u": {"$set": {"note": "a very long note"}}}]},
    )
    .await;
    ck.check(
        "FOR INSERT: updates aren't checked",
        matches!(&r, Ok(d) if d.get_i32("nModified") == Ok(1)),
        format!("{r:?}"),
    );

    // ---- beside the collection's own validator -----------------------------
    cmd(
        &m,
        doc! {"collMod": "orders", "validator": {"qty": {"$gte": -100, "$lte": 100}}},
    )
    .await
    .unwrap();
    let r = cmd(
        &m,
        doc! {"insert": "orders", "documents": [{"_id": 50, "qty": 500}]},
    )
    .await;
    ck.refused(
        "the validator still refuses its documents",
        &r,
        121,
        "Document failed validation",
    );
    let r = cmd(
        &m,
        doc! {"insert": "orders", "documents": [{"_id": 51, "qty": -500}]},
    )
    .await;
    ck.refused(
        "a document both refuse: the validation's answer",
        &r,
        121,
        "qty must be positive",
    );
    let r = cmd(
        &m,
        doc! {"insert": "orders", "documents": [{"_id": 52, "qty": 500}], "bypassDocumentValidation": true},
    )
    .await;
    ck.wrote("bypassDocumentValidation skips the validator alone", &r, 1);

    // ---- DROP VALIDATION ---------------------------------------------------
    let r = sql(&mut c, "DROP VALIDATION v_qty").await;
    ck.check("DROP VALIDATION", r.is_ok(), format!("{r:?}"));
    let r = cmd(
        &m,
        doc! {"insert": "orders", "documents": [{"_id": 60, "qty": 0}]},
    )
    .await;
    ck.wrote("after DROP: the document is written", &r, 1);
    sql(&mut c, "DROP VALIDATION v_stock").await.unwrap();

    // ---- cost per document -------------------------------------------------
    let per_doc = |n: i32, ms: f64| ms / f64::from(n);
    let started = Instant::now();
    for i in 0..100 {
        cmd(
            &m,
            doc! {"insert": "timed", "documents": [{"_id": i, "qty": 1}]},
        )
        .await
        .unwrap();
    }
    let plain = per_doc(100, started.elapsed().as_secs_f64() * 1000.0);
    sql(
        &mut c,
        &format!(
            "CREATE VALIDATION v_timed ON timed FOR INSERT, UPDATE LANGUAGE kirun AS '{QTY_RULE}'"
        ),
    )
    .await
    .unwrap();
    let started = Instant::now();
    for i in 100..200 {
        cmd(
            &m,
            doc! {"insert": "timed", "documents": [{"_id": i, "qty": 1}]},
        )
        .await
        .unwrap();
    }
    let checked = per_doc(100, started.elapsed().as_secs_f64() * 1000.0);
    println!(
        "cost: {plain:.2} ms per one-document insert without a validation, {checked:.2} with a KIRun one"
    );

    let _ = sql(&mut c, &format!("DROP DATABASE {DB}")).await;
    let _ = m.drop().await;
    println!("{} passed, {} failed", ck.passed, ck.failed.len());
    assert!(ck.failed.is_empty(), "failed: {:#?}", ck.failed);
}
