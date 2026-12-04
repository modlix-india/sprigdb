use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use sprig_common::ids::{DbId, ObjectId, TenantId};
use sprig_engine::log::SyncMode;
use sprig_engine::txn::TxnOptions;
use sprig_engine::{EngineConfig, StoreKind};
use sprig_streams::changes::{ChangeConfig, ChangeLog};
use sqlparser::dialect::MySqlDialect;
use sqlparser::parser::Parser;

use super::*;
use crate::engine::plan::{self, BindCtx, Names};
use crate::engine::table::{self, Parsed};

const TENANT: TenantId = TenantId(64_306_000_101);
const DB: DbId = DbId(1);

const ITEMS: &str = "CREATE TABLE `items` (\n  `id` int(11) NOT NULL,\n  `name` varchar(20) DEFAULT NULL,\n  `price` decimal(30,2) DEFAULT NULL,\n  `raw` varbinary(8) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";

const OTHER: &str = "CREATE TABLE `other` (\n  `id` int(11) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";

/// A table with an embedded column `emb` and a new generation's shadow, as
/// the embedded-column DDL makes them.
const DOCS: &str = "CREATE TABLE `docs` (\n  `id` int(11) NOT NULL,\n  `body` varchar(40) DEFAULT NULL,\n  `emb` varbinary(8) DEFAULT NULL,\n  `_sprig_emb_emb_src` varchar(40) DEFAULT NULL INVISIBLE,\n  `_sprig_emb_emb_hash` binary(4) DEFAULT NULL INVISIBLE,\n  `_sprig_emb_emb_g2` varbinary(8) DEFAULT NULL INVISIBLE,\n  `_sprig_emb_emb_g2_hash` binary(4) DEFAULT NULL INVISIBLE,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";

struct Fake(HashMap<String, Arc<Parsed>>);

impl Names for Fake {
    fn engine_db(&self, db: DbId) -> bool {
        db == DB
    }
    fn table(&self, _db: DbId, name: &str) -> Option<Arc<Parsed>> {
        self.0.get(&name.to_lowercase()).cloned()
    }
    fn other_relation(&self, _db: DbId, _name: &str) -> bool {
        false
    }
    fn db_name(&self, _db: DbId) -> String {
        "shop".into()
    }
    fn db_by_name(&self, name: &str) -> Option<DbId> {
        (name == "shop").then_some(DB)
    }
    fn version(&self) -> u64 {
        1
    }
}

struct Bed {
    eng: crate::engine::Engine,
    log: ChangeLog,
    names: Fake,
    dir: std::path::PathBuf,
}

impl Drop for Bed {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn bed(tag: &str) -> Bed {
    let dir = std::env::temp_dir().join(format!("sprig-gw-tchanges-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut cfg = EngineConfig::new(dir.join("engine"));
    cfg.store = StoreKind::Mem;
    cfg.log.sync = SyncMode::Off;
    cfg.checkpoint_interval = Duration::ZERO;
    let inner = sprig_engine::Engine::open(cfg).unwrap();
    let log = ChangeLog::open(&inner, dir.join("changes"), ChangeConfig::default()).unwrap();
    let mut t = HashMap::new();
    t.insert(
        "items".to_owned(),
        Arc::new(table::parse(ObjectId(10), 1, DB, ITEMS)),
    );
    t.insert(
        "other".to_owned(),
        Arc::new(table::parse(ObjectId(11), 1, DB, OTHER)),
    );
    t.insert(
        "docs".to_owned(),
        Arc::new(table::parse(ObjectId(12), 1, DB, DOCS)),
    );
    Bed {
        eng: crate::engine::Engine::new(inner),
        log,
        names: Fake(t),
        dir,
    }
}

impl Bed {
    async fn sql(&self, sql: &str) {
        let stmt = Parser::parse_sql(&MySqlDialect {}, sql).unwrap().remove(0);
        let cx = BindCtx {
            tenant: TENANT,
            names: &self.names,
            current: Some(DB),
            backslash: true,
        };
        let p = plan::bind(&cx, &stmt).unwrap().unwrap();
        self.eng
            .run(TENANT.0, &p, &[], false, TxnOptions::default())
            .await
            .unwrap();
    }

    fn watched(&self) -> HashMap<u32, Watched> {
        let def = match &*self.names.0["items"] {
            Ok(d) => Arc::clone(d),
            Err(e) => panic!("{e}"),
        };
        HashMap::from([(
            10,
            Watched {
                def,
                db: "shop".into(),
            },
        )])
    }

    /// Reads until `n` events came (or 5 s passed), from `token`.
    async fn events(
        &self,
        token: Option<String>,
        from_ms: i64,
        n: usize,
        consumer: &str,
    ) -> (Vec<Event>, String) {
        let w = self.watched();
        let mut out = Vec::new();
        let mut tk = token;
        let until = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let b = read(
                &self.eng,
                &self.log,
                TENANT.0,
                &w,
                tk.as_deref(),
                from_ms,
                PAGE_BYTES,
                Duration::from_millis(200),
                consumer,
            )
            .await
            .unwrap();
            out.extend(b.events);
            tk = Some(b.next);
            if out.len() >= n || std::time::Instant::now() > until {
                return (out, tk.unwrap_or_default());
            }
        }
    }
}

#[tokio::test]
async fn row_changes_become_events_with_images() {
    let b = bed("images");
    b.sql("INSERT INTO items VALUES (1, 'one', 1.50, X'00ff'), (2, 'two', NULL, NULL)")
        .await;
    b.sql("INSERT INTO other VALUES (7)").await;
    b.sql("UPDATE items SET name = 'uno', price = 1234567890123456789.10 WHERE id = 1")
        .await;
    b.sql("DELETE FROM items WHERE id = 2").await;
    let (ev, next) = b.events(None, 0, 4, "c1").await;
    let ops: Vec<&str> = ev.iter().map(|e| e.op).collect();
    assert_eq!(ops, ["c", "c", "u", "d"], "{ev:#?}");
    assert_eq!(ev[0].key, json!({"id": 1}));
    assert_eq!(
        ev[0].after,
        Some(json!({"id": 1, "name": "one", "price": 1.5, "raw": "AP8="}))
    );
    assert_eq!(ev[0].before, None);
    assert_eq!(
        ev[2].before,
        Some(json!({"id": 1, "name": "one", "price": 1.5, "raw": "AP8="}))
    );
    // A decimal a double can't hold exactly is its text.
    assert_eq!(
        ev[2].after,
        Some(json!({"id": 1, "name": "uno", "price": "1234567890123456789.10", "raw": "AP8="}))
    );
    assert_eq!(ev[3].after, None);
    assert_eq!(
        ev[3].before,
        Some(json!({"id": 2, "name": "two", "price": null, "raw": null}))
    );
    assert_eq!(ev[3].envelope["source"]["object"], json!("items"));
    assert_eq!(ev[3].envelope["source"]["db"], json!("shop"));
    assert_eq!(ev[3].envelope["op"], json!("d"));
    // Tokens order the events; resuming after one gives the rest.
    let (rest, _) = b.events(Some(ev[1].token.clone()), 0, 2, "c2").await;
    assert_eq!(rest, ev[2..].to_vec());
    // Nothing new after the last token.
    let (none, _) = b.events(Some(next.clone()), 0, 1, "c1").await;
    assert!(none.is_empty());
    // A later change comes after it (the kept reader).
    b.sql("INSERT INTO items VALUES (3, 'three', 3, NULL)")
        .await;
    let (more, _) = b.events(Some(next), 0, 1, "c1").await;
    assert_eq!(more.len(), 1);
    assert_eq!(more[0].key, json!({"id": 3}));
}

#[tokio::test]
async fn a_start_time_leaves_out_earlier_changes() {
    let b = bed("from");
    b.sql("INSERT INTO items VALUES (1, 'one', 1, NULL)").await;
    let (first, _) = b.events(None, 0, 1, "").await;
    assert_eq!(first.len(), 1);
    let from = first[0].ts_ms + 1;
    tokio::time::sleep(Duration::from_millis(5)).await;
    b.sql("INSERT INTO items VALUES (2, 'two', 2, NULL)").await;
    let (ev, _) = b.events(None, from, 1, "").await;
    assert_eq!(ev.len(), 1, "{ev:#?}");
    assert_eq!(ev[0].key, json!({"id": 2}));
}

/// Wall-clock milliseconds, as a "changes since T" reader's T is taken.
fn wall_ms() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

/// Bulk multi-row inserts as fast as they go: every change's commit time
/// is at or below the wall clock when its statement was acknowledged, so a
/// reader that starts from a later wall-clock time (a retrieval index or an
/// embedded column created after the load) sees none of them.
#[tokio::test]
async fn bulk_inserts_commit_at_or_below_the_wall_clock() {
    const ROWS: usize = 500;
    const STATEMENTS: usize = 40;
    let b = bed("bulk");
    let mut acked = Vec::with_capacity(STATEMENTS);
    for s in 0..STATEMENTS {
        let vals: Vec<String> = (0..ROWS)
            .map(|i| {
                let id = s * ROWS + i;
                format!("({id}, 'n{id}', {id}, NULL)")
            })
            .collect();
        b.sql(&format!("INSERT INTO items VALUES {}", vals.join(", ")))
            .await;
        acked.push(wall_ms());
    }
    let since = wall_ms() + 1;
    let (all, _) = b.events(None, 0, ROWS * STATEMENTS, "bulk-all").await;
    assert_eq!(all.len(), ROWS * STATEMENTS);
    let mut ahead = 0usize;
    let mut worst = i64::MIN;
    for (i, e) in all.iter().enumerate() {
        let lead = e.ts_ms - acked[i / ROWS];
        worst = worst.max(lead);
        if lead > 0 {
            ahead += 1;
        }
    }
    assert_eq!(
        ahead, 0,
        "{ahead} changes stamped after their acknowledgement (worst +{worst} ms)"
    );
    tokio::time::sleep(Duration::from_millis(5)).await;
    let (late, _) = b.events(None, since, 1, "bulk-late").await;
    assert!(
        late.is_empty(),
        "{} changes after a later start time",
        late.len()
    );
}

/// A reader that starts at a time and then goes on from each token (as the
/// retrieval job, the embedding runner and the orphan sweep do) gets the
/// changes at or after that time only: the log's margin before it never
/// comes through a token, however small the pages.
#[tokio::test]
async fn a_read_from_a_time_then_its_tokens_leaves_the_margin_out() {
    let b = bed("margin");
    for s in 0..10 {
        let vals: Vec<String> = (0..200)
            .map(|i| {
                let id = s * 200 + i;
                format!("({id}, 'old{id}', {id}, NULL)")
            })
            .collect();
        b.sql(&format!("INSERT INTO items VALUES {}", vals.join(", ")))
            .await;
    }
    // Every old change is in the log before the start time is taken.
    let (old, _) = b.events(None, 0, 2000, "margin-all").await;
    assert_eq!(old.len(), 2000);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let since = wall_ms();
    tokio::time::sleep(Duration::from_millis(5)).await;
    b.sql("INSERT INTO items VALUES (5000, 'new', 1, NULL), (5001, 'new', 2, NULL)")
        .await;
    let w = b.watched();
    let mut token: Option<String> = None;
    let mut got = Vec::new();
    for _ in 0..200 {
        let r = read(
            &b.eng,
            &b.log,
            TENANT.0,
            &w,
            token.as_deref(),
            if token.is_none() { since } else { 0 },
            1024,
            Duration::ZERO,
            "margin-reader",
        )
        .await
        .unwrap();
        got.extend(r.events.iter().map(|e| e.key.clone()));
        token = Some(r.next);
        if r.at_end {
            break;
        }
    }
    assert_eq!(got, vec![json!({"id": 5000}), json!({"id": 5001})]);
}

#[test]
fn decimals_and_tokens() {
    assert_eq!(decimal("1.50"), json!(1.5));
    assert_eq!(decimal("10"), json!(10.0));
    assert_eq!(
        decimal("12345678901234567890.1234567891"),
        json!("12345678901234567890.1234567891")
    );
    assert_eq!(ms_of(cts_of_ms(1_762_508_100_123)), 1_762_508_100_123);
}

#[test]
fn delete_keys_decode_from_the_row_key() {
    let def = match table::parse(ObjectId(10), 1, DB, ITEMS) {
        Ok(d) => d,
        Err(e) => panic!("{e}"),
    };
    let sp = crate::engine::keys::Space::plain(TENANT.0, 10, vec![], false, &def);
    let k = crate::engine::keys::row_key(&sp, &def, &[Datum::Int(42)]).unwrap();
    assert_eq!(key_of_bytes(&def, false, &k), json!({"id": 42}));
}

#[tokio::test]
async fn an_embedded_columns_fill_isnt_a_change_and_its_hidden_columns_are_left_out() {
    let b = bed("embed");
    let def = match &*b.names.0["docs"] {
        Ok(d) => Arc::clone(d),
        Err(e) => panic!("{e}"),
    };
    let w = HashMap::from([(
        12,
        Watched {
            def,
            db: "shop".into(),
        },
    )]);
    b.sql("INSERT INTO docs (id, body) VALUES (1, 'one')").await;
    // The fill of the current generation, then of a new one's shadow.
    b.sql("UPDATE docs SET emb = X'01', _sprig_emb_emb_hash = X'0A0B0C0D' WHERE id = 1")
        .await;
    b.sql("UPDATE docs SET _sprig_emb_emb_g2 = X'02', _sprig_emb_emb_g2_hash = X'0A0B0C0E' WHERE id = 1")
        .await;
    // A user's change, and a user writing the vector alone.
    b.sql("UPDATE docs SET body = 'uno' WHERE id = 1").await;
    b.sql("UPDATE docs SET emb = X'03' WHERE id = 1").await;
    let mut out = Vec::new();
    let mut tk: Option<String> = None;
    let until = std::time::Instant::now() + Duration::from_secs(5);
    while out.len() < 3 && std::time::Instant::now() < until {
        let r = read(
            &b.eng,
            &b.log,
            TENANT.0,
            &w,
            tk.as_deref(),
            0,
            PAGE_BYTES,
            Duration::from_millis(200),
            "e1",
        )
        .await
        .unwrap();
        out.extend(r.events);
        tk = Some(r.next);
    }
    let ops: Vec<&str> = out.iter().map(|e| e.op).collect();
    assert_eq!(ops, ["c", "u", "u"], "{out:#?}");
    assert_eq!(
        out[0].after,
        Some(json!({"id": 1, "body": "one", "emb": null}))
    );
    assert_eq!(
        out[1].before,
        Some(json!({"id": 1, "body": "one", "emb": "AQ=="}))
    );
    assert_eq!(
        out[1].after,
        Some(json!({"id": 1, "body": "uno", "emb": "AQ=="}))
    );
    assert_eq!(
        out[2].after,
        Some(json!({"id": 1, "body": "uno", "emb": "Aw=="}))
    );
    assert!(
        !out[1].envelope.to_string().contains("_sprig_emb_"),
        "{}",
        out[1].envelope
    );
    assert!(embedding_hidden("_SPRIG_EMB_x_src") && !embedding_hidden("_sprig_live"));
}

impl Bed {
    /// `ALTER TABLE items ...` (`sql`) whose result is definition `new`:
    /// staged, then published and applied as the catalog would.
    async fn alter_items(&mut self, sql: &str, new: &str) {
        let d0 = match &*self.names.0["items"] {
            Ok(d) => Arc::clone(d),
            Err(e) => panic!("{e}"),
        };
        let d1 = table::parse(ObjectId(10), d0.version + 1, DB, new).unwrap();
        let a = crate::engine::alter::read(sql).expect("an ALTER TABLE");
        let sess = crate::engine::ddl::Session {
            env: crate::engine::assign::Env::STRICT,
            wait: Duration::from_millis(500),
            db: "shop".into(),
            conn: 7,
            account: ("root".into(), "%".into()),
        };
        let staged = self
            .eng
            .alter_stage(TENANT.0, &d0, &d1, &a, &sess)
            .await
            .unwrap();
        self.names
            .0
            .insert("items".into(), Arc::new(Ok(Arc::clone(&d1))));
        self.eng.alter_apply(staged, &d1).await.unwrap();
    }

    async fn row_gen(&self) -> u16 {
        let d = match &*self.names.0["items"] {
            Ok(d) => Arc::clone(d),
            Err(e) => panic!("{e}"),
        };
        self.eng.space(TENANT.0, &d).await.unwrap().layout.row_gen
    }
}

/// Changes committed before a definition change that copies every row
/// into a new row generation (a column retyped to another family), read
/// after it as a trigger, sink or feed behind the change reads them: each
/// is still one event, with the values the row had, and the copies aren't
/// changes. They were left out ("no longer decodes"): an after-commit
/// trigger lost the rows written just before `ALTER TABLE ... MODIFY`
/// (SE1780).
#[tokio::test]
async fn changes_from_before_a_rewrite_read_after_it_are_events() {
    let mut b = bed("rewrite");
    b.sql("INSERT INTO items VALUES (1, 'one', 1.50, NULL), (2, 'two', 2.25, NULL)")
        .await;
    b.sql("UPDATE items SET name = 'uno' WHERE id = 1").await;
    b.alter_items(
        "ALTER TABLE items MODIFY price DOUBLE",
        &ITEMS.replace("`price` decimal(30,2)", "`price` double"),
    )
    .await;
    let g1 = b.row_gen().await;
    assert_ne!(g1, 0, "the change copies the rows");
    b.sql("INSERT INTO items VALUES (3, 'three', 3.5, NULL)")
        .await;
    // Two rewrites behind: the first generation's layout is still found.
    b.alter_items(
        "ALTER TABLE items MODIFY price VARCHAR(20)",
        &ITEMS.replace("`price` decimal(30,2)", "`price` varchar(20)"),
    )
    .await;
    assert_ne!(b.row_gen().await, g1, "the second change copies the rows");
    b.sql("INSERT INTO items VALUES (4, 'four', 'x4', NULL)")
        .await;
    b.sql("DELETE FROM items WHERE id = 2").await;
    let (ev, _) = b.events(None, 0, 6, "rw").await;
    let got: Vec<(&str, J)> = ev.iter().map(|e| (e.op, e.key.clone())).collect();
    assert_eq!(
        got,
        [
            ("c", json!({"id": 1})),
            ("c", json!({"id": 2})),
            ("u", json!({"id": 1})),
            ("c", json!({"id": 3})),
            ("c", json!({"id": 4})),
            ("d", json!({"id": 2})),
        ],
        "{ev:#?}"
    );
    // The values the row had: a DECIMAL then, a DOUBLE then, text now.
    assert_eq!(
        ev[0].after,
        Some(json!({"id": 1, "name": "one", "price": 1.5, "raw": null}))
    );
    assert_eq!(
        ev[2].before,
        Some(json!({"id": 1, "name": "one", "price": 1.5, "raw": null}))
    );
    assert_eq!(
        ev[2].after,
        Some(json!({"id": 1, "name": "uno", "price": 1.5, "raw": null}))
    );
    assert_eq!(
        ev[3].after,
        Some(json!({"id": 3, "name": "three", "price": 3.5, "raw": null}))
    );
    assert_eq!(
        ev[4].after,
        Some(json!({"id": 4, "name": "four", "price": "x4", "raw": null}))
    );
    // The delete is of today's generation (the copy's row): its image as
    // the second change stored it.
    assert_eq!(
        ev[5].before,
        Some(json!({"id": 2, "name": "two", "price": "2.25", "raw": null}))
    );
}
