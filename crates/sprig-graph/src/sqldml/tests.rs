use std::collections::BTreeMap;

use super::*;

fn dml(sql: &str) -> GraphDml {
    match parse(sql) {
        Some(Ok(d)) => d,
        Some(Err(e)) => panic!("{sql}: {e}"),
        None => panic!("{sql}: not a graph write"),
    }
}

fn cypher(sql: &str) -> String {
    let d = dml(sql);
    // The Cypher parses, and is exactly the statement's clauses.
    let q = crate::parser::parse(&d.cypher).unwrap_or_else(|e| panic!("{}: {e}", d.cypher));
    d.check(&q).unwrap_or_else(|e| panic!("{}: {e}", d.cypher));
    d.cypher
}

#[test]
fn each_statement_becomes_its_cypher() {
    assert_eq!(
        cypher(
            "INSERT INTO GRAPH social (:Person {name: 'Ann', age: 31}), (:Person {name: 'Bob'})"
        ),
        "CREATE (:Person {name: 'Ann', age: 31}), (:Person {name: 'Bob'})"
    );
    assert_eq!(
        cypher(
            "insert into graph shop.social (a)-[:KNOWS {since: 2020}]->(b) \
             FROM MATCH (a IS Person), (b IS Person) WHERE a.name = 'Ann' AND b.name = 'Bob';"
        ),
        "MATCH (a IS Person), (b IS Person) WHERE a.name = 'Ann' AND b.name = 'Bob' \
         CREATE (a)-[:KNOWS {since: 2020}]->(b)"
    );
    let d = dml("INSERT INTO GRAPH `my g` (:P) ");
    assert_eq!((d.db, d.graph.as_str()), (None, "my g"));
    let d = dml("INSERT INTO GRAPH `db`.`g` (:P)");
    assert_eq!((d.db.as_deref(), d.graph.as_str()), (Some("db"), "g"));
    assert_eq!(
        cypher(
            "MERGE INTO GRAPH social (p:Person {name: 'Cat'}) ON CREATE SET p.n = 1 \
             ON MATCH SET p.n = p.n + 1 RETURNING p.n AS n"
        ),
        "MERGE (p:Person {name: 'Cat'}) ON CREATE SET p.n = 1 ON MATCH SET p.n = p.n + 1 \
         RETURN p.n AS n"
    );
    assert_eq!(
        cypher(
            "UPDATE GRAPH social SET p.age = 32, p:Member REMOVE p.nick, p:Guest \
             FROM MATCH (p IS Person) WHERE p.name = 'Ann'"
        ),
        "MATCH (p IS Person) WHERE p.name = 'Ann' SET p.age = 32, p:Member REMOVE p.nick, p:Guest"
    );
    assert_eq!(
        cypher("UPDATE GRAPH social REMOVE p.nick FROM MATCH (p:Person)"),
        "MATCH (p:Person) REMOVE p.nick"
    );
    assert_eq!(
        cypher(
            "DELETE r FROM GRAPH social MATCH (:Person)-[r:KNOWS]->(:Person) WHERE r.since < 2000"
        ),
        "MATCH (:Person)-[r:KNOWS]->(:Person) WHERE r.since < 2000 DELETE r"
    );
    assert_eq!(
        cypher(
            "DETACH DELETE p FROM GRAPH social MATCH (p:Person {name: 'Bob'}) RETURNING count(*) AS n"
        ),
        "MATCH (p:Person {name: 'Bob'}) DETACH DELETE p RETURN count(*) AS n"
    );
    // An optional match: the condition filters rows, after it.
    assert_eq!(
        cypher(
            "UPDATE GRAPH g SET a.n = 1 FROM MATCH (a:P) OPTIONAL MATCH (a)-->(b) WHERE b IS NULL"
        ),
        "MATCH (a:P) OPTIONAL MATCH (a)-->(b) WITH * WHERE b IS NULL SET a.n = 1"
    );
}

#[test]
fn sql_queries_are_row_sources() {
    let d = dml(
        "INSERT INTO GRAPH social (:Customer {cid: c.id, name: c.name}) \
         FROM (SELECT id, name FROM customers WHERE active = 1) AS c",
    );
    assert_eq!(
        d.cypher,
        "UNWIND $__sql0 AS `c` CREATE (:Customer {cid: c.id, name: c.name})"
    );
    assert_eq!(
        d.sql_sources().collect::<Vec<_>>(),
        vec![("SELECT id, name FROM customers WHERE active = 1", "__sql0")]
    );
    let q = crate::parser::parse(&d.cypher).unwrap();
    d.check(&q).unwrap();
    // A table's rows joined to graph nodes.
    let c = cypher(
        "INSERT INTO GRAPH shop (c)-[:BOUGHT {qty: o.qty}]->(p) \
         FROM (SELECT customer_id, sku, qty FROM orders) o, \
              MATCH (c:Customer), (p:Product) WHERE c.cid = o.customer_id AND p.sku = o.sku",
    );
    assert_eq!(
        c,
        "UNWIND $__sql0 AS `o` MATCH (c:Customer), (p:Product) \
         WHERE c.cid = o.customer_id AND p.sku = o.sku CREATE (c)-[:BOUGHT {qty: o.qty}]->(p)"
    );
    // A condition after an SQL source.
    let c = cypher("INSERT INTO GRAPH g (:P {n: r.n}) FROM (SELECT 1 AS n) r WHERE r.n > 0");
    assert_eq!(
        c,
        "UNWIND $__sql0 AS `r` WITH * WHERE r.n > 0 CREATE (:P {n: r.n})"
    );
    // Two sources need two names.
    let e = parse("INSERT INTO GRAPH g (:P) FROM (SELECT 1) MATCH (a)").unwrap();
    assert!(e.is_err());
}

#[test]
fn the_cheap_look() {
    assert!(mentions("  /* x */ -- y\n insert into graph g (:P)"));
    assert!(mentions("DETACH DELETE p FROM GRAPH g MATCH (p)"));
    assert!(!mentions(
        "SELECT * FROM GRAPH_TABLE (g MATCH (a) COLUMNS (a.x AS x))"
    ));
    assert!(!mentions("CREATE GRAPH g"));
    assert!(!mentions("/* unclosed INSERT INTO GRAPH g (:P)"));
    let long = format!("INSERT INTO t VALUES ('{}', 'graph')", "x".repeat(5000));
    assert!(!mentions(&long));
}

#[test]
fn sql_statements_on_a_table_named_graph_are_not_graph_writes() {
    for s in [
        "INSERT INTO graph (a, b) VALUES (1, 2)",
        "INSERT INTO graph VALUES (1, 2)",
        "INSERT INTO graph SELECT * FROM t",
        "INSERT INTO graph SET a = 1",
        "UPDATE graph SET a = 1 WHERE b = 2",
        "UPDATE graph g SET g.a = 1 WHERE g.id = 2",
        "DELETE FROM graph WHERE id = 1",
        "DELETE g FROM graph g JOIN t ON t.id = g.id",
        "SELECT * FROM GRAPH_TABLE (g MATCH (a) COLUMNS (a.x AS x)) AS t",
        "CREATE GRAPH social",
        "MERGE INTO graph USING t ON 1",
    ] {
        assert!(parse(s).is_none(), "{s}");
    }
}

#[test]
fn malformed_graph_writes_are_errors() {
    for s in [
        "UPDATE GRAPH g SET p.x = 1 FROM MATCH",
        "UPDATE GRAPH g SET FROM MATCH (p)",
        "INSERT INTO GRAPH g (:P) FROM",
        "INSERT INTO GRAPH g (:P) FROM MATCH (a) WHERE",
        "INSERT INTO GRAPH g (:P) RETURNING",
        "MERGE INTO GRAPH g (p:P) ON DELETE SET p.x = 1",
        "INSERT INTO GRAPH g (:P {n: 'x)",
    ] {
        match parse(s) {
            Some(Err(e)) => assert_eq!(e.code(), Some(SprigCode::GraphSyntax), "{s}"),
            other => {
                // An unclosed quote isn't lexed as a graph write at all.
                assert!(other.is_none() && s.contains("'x)"), "{s}: {other:?}");
            }
        }
    }
}

#[test]
fn cypher_clauses_inside_parts_are_refused() {
    for s in [
        // A clause after the items.
        "UPDATE GRAPH g SET p.x = 1 WITH p MATCH (q) DETACH DELETE q FROM MATCH (p)",
        // A procedure call in a source.
        "INSERT INTO GRAPH g (a)-[:R]->(a) FROM MATCH (a) CALL db.labels() YIELD label",
        // A subquery clause.
        "INSERT INTO GRAPH g (a)-[:R]->(a) FROM MATCH (a) CALL { MATCH (b) DETACH DELETE b }",
        // An index command.
        "INSERT INTO GRAPH g (a) FROM MATCH (a) CREATE INDEX i FOR (n:P) ON (n.x)",
        // More patterns written as a second CREATE.
        "INSERT INTO GRAPH g (:P) CREATE (:Q)",
        // GQL's FOR becomes UNWIND: an extra clause.
        "UPDATE GRAPH g SET p.x = 1 FROM MATCH (p) FOR y IN [1, 2]",
    ] {
        let d = match parse(s) {
            Some(Ok(d)) => d,
            Some(Err(_)) => continue,
            None => panic!("{s}: not a graph write"),
        };
        if let Ok(q) = crate::parser::parse(&d.cypher) {
            let e = d.check(&q).expect_err(s);
            assert_eq!(e.code(), Some(SprigCode::GraphSyntax), "{s}");
        }
    }
}

#[test]
fn sql_strings_and_comments() {
    assert_eq!(
        cypher("INSERT INTO GRAPH g (:P {s: 'it''s', t: \"a\"\"b\", u: 'c\\'d'}) -- a comment"),
        "CREATE (:P {s: 'it\\'s', t: \"a\\\"b\", u: 'c\\'d'})"
    );
    assert_eq!(
        cypher(
            "UPDATE GRAPH g /* why */ SET p.from = 1 # end\n FROM MATCH (p:From) WHERE p.on = 2"
        ),
        "MATCH (p:From) WHERE p.on = 2 SET p.from = 1"
    );
}

#[test]
fn placeholders_take_sql_or_cypher_literals() {
    let s = "INSERT INTO GRAPH g (:P {n: ?, s: ?}) FROM (SELECT ? AS x) AS r WHERE r.x > ?";
    let sql = vec![
        "1".to_owned(),
        "'a'".to_owned(),
        "'it''s'".to_owned(),
        "4".to_owned(),
    ];
    let cy = vec![
        "1".to_owned(),
        "'a'".to_owned(),
        "'it\\'s'".to_owned(),
        "4".to_owned(),
    ];
    assert_eq!(
        bind_params(s, &sql, &cy).unwrap(),
        "INSERT INTO GRAPH g (:P {n: 1, s: 'a'}) FROM (SELECT 'it''s' AS x) AS r WHERE r.x > 4"
    );
    assert!(bind_params(s, &sql[..2], &cy[..2]).is_none());
}

#[test]
fn sql_values_become_graph_values() {
    let v = |ty: u8, bin: bool, t: &str| sql_value(ty, bin, Some(t.as_bytes()));
    assert_eq!(sql_value(3, false, None), Value::Null);
    assert_eq!(v(8, false, "-42"), Value::Int(-42));
    assert_eq!(
        v(8, false, "18446744073709551615"),
        Value::Float(18_446_744_073_709_551_615.0)
    );
    assert_eq!(v(246, false, "12"), Value::Int(12));
    assert_eq!(v(246, false, "12.50"), Value::Float(12.5));
    assert_eq!(v(5, false, "0.25"), Value::Float(0.25));
    assert_eq!(
        v(10, false, "2026-12-05"),
        Value::Date(chrono::NaiveDate::from_ymd_opt(2026, 12, 5).unwrap())
    );
    assert!(matches!(
        v(12, false, "2026-12-05 10:11:12.5"),
        Value::LocalDateTime(_)
    ));
    assert!(matches!(
        v(7, false, "2026-12-05 10:11:12"),
        Value::LocalDateTime(_)
    ));
    assert!(matches!(v(11, false, "10:11:12"), Value::LocalTime(_)));
    assert_eq!(v(11, false, "30:00:00"), Value::String("30:00:00".into()));
    assert_eq!(
        v(10, false, "0000-00-00"),
        Value::String("0000-00-00".into())
    );
    assert_eq!(
        v(245, false, "[1, \"a\"]"),
        Value::List(vec![Value::Int(1), Value::String("a".into())])
    );
    assert_eq!(sql_value(16, false, Some(&[1, 2])), Value::Int(258));
    assert_eq!(v(252, true, "ab"), Value::Bytes(b"ab".to_vec()));
    assert_eq!(v(253, false, "ab"), Value::String("ab".into()));
}

#[test]
fn counters_become_the_answer() {
    let mut m = BTreeMap::new();
    assert_eq!(summary(&m), (0, String::new()));
    m.insert("properties-set".to_owned(), 4);
    m.insert("nodes-created".to_owned(), 2);
    m.insert("labels-added".to_owned(), 2);
    assert_eq!(
        summary(&m),
        (
            8,
            "Nodes created: 2, Properties set: 4, Labels added: 2".to_owned()
        )
    );
}
