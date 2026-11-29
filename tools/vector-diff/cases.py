"""The VECTOR differential cases: (id, setup, sql). The same list runs on
MariaDB 11.8 (record.py, black box) and on SprigDB's MariaDB port
(crates/sprig-gateway/tests/vector_sql_live.rs reads the recorded JSON).
Every result is text: binary values are wrapped in HEX()."""

FIXTURE = [
    "CREATE TABLE fx (id INT PRIMARY KEY, v VECTOR(3), b VARBINARY(12), s VARCHAR(20), t TEXT, d DOUBLE)",
    "INSERT INTO fx VALUES (1, VEC_FromText('[1,2,3]'), VEC_FromText('[1,2,3]'), 'abcd', 'abcd', 1.5), (2, NULL, x'00', '[1,2,3]', NULL, NULL), (3, VEC_FromText('[0.1,0.2,0.3]'), x'0000c07f0000803f0000803f', NULL, NULL, 2)",
    "CREATE TABLE gx (id INT PRIMARY KEY, v VECTOR(2) NOT NULL, VECTOR INDEX (v) DISTANCE=cosine)",
    "INSERT INTO gx VALUES (1, VEC_FromText('[1,0]')), (2, VEC_FromText('[0,1]')), (3, VEC_FromText('[1,1]')), (4, VEC_FromText('[0.5,0.25]')), (5, VEC_FromText('[-1,2]'))",
    "CREATE TABLE ge (id INT PRIMARY KEY, v VECTOR(2) NOT NULL, VECTOR INDEX (v))",
    "INSERT INTO ge SELECT * FROM gx",
    "CREATE TABLE gn (id INT PRIMARY KEY, v VECTOR(2))",
]

texts = ['', ' ', '1', 'abc', '[', '[1', '[1,', '[1,2', '[1,x]', '[x]', '[.5]', '[5.]', '["1"]', '[true]', '[null]', '[[1]]',
         '[{}]', '[1 2]', '[1,]', '[,1]', '[]', '[ ]', '[1]x', '[1] ]', '{}', '"a"', 'true', 'null', '[-]', '[-1]', '[--1]',
         '[1e]', '[1e+]', '[1e+2]', '[01]', '[1.]', '[1.e2]', '[0.5e-2]', '[1,2,]', '[1;2]', ' [1]', '[1E400]', '[-1e39]',
         '[1e-400]', '[0x1]', '[Infinity]', '[NaN]', '[1,"a"]', '[1,[2]]', '[1,true]', '[1,null]', '[1,{"a":1}]', '[2,,3]',
         '[1 ,2]', 'x[1]', '[1]]', '[-0.0]', '[1e5]', '[1E-5]', '[12345678901234567890]', '[-', '[1.5', '[1e', '[1,2 ',
         '[1 ', '["a', '[t', '[tru]', '[nul', '[1,-]', '[ 1, 2, 3 ]', '[0]', '[-0]', '[00]', '[0.]', '[-.5]', '[1e1.5]',
         '[1ee1]', '[1e19]', '[1e20]', '[1.84467435e19]', '[1.8446744e19]', '[1e39, x]', '[1e39, 1']

values = ['1.17549435e-38', '1e-7', '0.0001', '123456', '1234567', '1e6', '100', '0', '-0', '0.1', '0.3', '3e-7', '1.5e-5',
          '0.00012345678', '123.456789', '1e-45', '16777217', '0.333333333', '2.5e10', '1e15', '9.99999e5', '999999.5',
          '-2.25', '1.0000001', '123456789012', '12345678901', '0.00000012345', '0.000001234567', '-0.000001234567', '1e11',
          '1e12', '1.5e14', '-1.5e14', '1e-8', '1.5e-8', '1e-10', '1e-14', '0.5', '1e-5', '123456.7', '99999.95', '-1e11',
          '-123456789012', '1.23457e-5', '-1.23457e-5', '-0.0000000001', '0.00000000012', '1.5e-10', '1.23456e11',
          '9.999999e11', '0.1234567', '-1.17549435e-38', '1e-40', '-1.5e-44', '1234565', '1234575', '0.000123455',
          '33554435', '3.14159265', '2.718281828', '6.02214076e23', '1.602e-19', '42', '7.5', '65504', '1e-3', '0.01']

def q(s):
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"

def cases():
    out = []
    def add(sql, setup=""):
        out.append((len(out) + 1, setup, sql))
    # A. VEC_FromText: the value and the warning.
    for t in texts:
        add(f"SELECT HEX(VEC_FromText({q(t)}))")
    add("SELECT HEX(VEC_FromText(concat('[', repeat('1,', 100), 'x]')))")
    add("SELECT HEX(VEC_FromText(concat('[', repeat('1,', 62), '1e39]')))")
    add("SELECT HEX(VEC_FromText(concat('[', repeat('1,', 100), '1 2]')))")
    add("SELECT HEX(VEC_FromText(1)), HEX(VEC_FromText(NULL)), HEX(VEC_FromText(x'5b315d'))")
    # B. VEC_ToText formatting.
    for v in values:
        add(f"SELECT VEC_ToText(VEC_FromText('[{v}]'))")
    add("SELECT VEC_ToText(x'0000c07f'), VEC_ToText(x'0000807f'), VEC_ToText(x'000080ff')")
    add("SELECT VEC_ToText(x'00')")
    add("SELECT VEC_ToText(x'0000803f00')")
    add("SELECT VEC_ToText(x''), VEC_ToText(NULL)")
    add("SELECT VEC_ToText('')")
    add("SELECT VEC_ToText(1)")
    add("SELECT VEC_ToText(b), VEC_ToText(v) FROM fx ORDER BY id")
    add("SELECT VEC_ToText(s) FROM fx")
    # C. Distances.
    pairs = [("[1,2,3]", "[4,5,6]"), ("[0.1,0.2,0.3]", "[0.4,0.5,0.7]"), ("[0,0,0]", "[1,2,3]"), ("[0,0,0]", "[0,0,0]"),
             ("[1,2]", "[1,2,3]"), ("[]", "[]"), ("[1,1]", "[1,1]"), ("[0.3,0.7,0.1]", "[0.3,0.7,0.1]"), ("[1,0]", "[-1,0]"),
             ("[1.5]", "[1.25]"), ("[0.1]", "[0.4]"), ("[0.1,0.2]", "[0.4,0.5]"), ("[1,2,3]", "[1,2,4]"),
             ("[1e19, 1e19]", "[-1e19, 1e19]"), ("[1e-30]", "[1]"), ("[3.5,-2.25,7,0.125]", "[-1,4,0.5,9]")]
    for a, b in pairs:
        add(f"SELECT VEC_DISTANCE_EUCLIDEAN(VEC_FromText('{a}'), VEC_FromText('{b}')) e, VEC_DISTANCE_COSINE(VEC_FromText('{a}'), VEC_FromText('{b}')) c")
    add("SELECT VEC_DISTANCE_EUCLIDEAN(x'00', VEC_FromText('[1]')), VEC_DISTANCE_COSINE(x'000000', x'0000803f')")
    add("SELECT VEC_DISTANCE_EUCLIDEAN(NULL, VEC_FromText('[1]')), VEC_DISTANCE_COSINE(VEC_FromText('[1]'), NULL), VEC_DISTANCE_EUCLIDEAN(NULL, NULL)")
    add("SELECT VEC_DISTANCE_EUCLIDEAN(x'0000c07f', VEC_FromText('[5]')), VEC_DISTANCE_EUCLIDEAN(x'0000807f', VEC_FromText('[5]')), VEC_DISTANCE_COSINE(x'0000c07f', VEC_FromText('[5]'))")
    add("SELECT VEC_DISTANCE_EUCLIDEAN(x'0000c07f0000803f', x'0000803f0000803f')")
    add("SELECT VEC_DISTANCE_EUCLIDEAN('abcd', 'abce')")
    add("SELECT VEC_DISTANCE_EUCLIDEAN(1, 2)")
    add("SELECT VEC_DISTANCE_EUCLIDEAN(1.5, x'0000803f')")
    add("SELECT VEC_DISTANCE_COSINE(_binary'abcdefgh', VEC_FromText('[1,2]'))")
    add("SELECT VEC_DISTANCE_EUCLIDEAN(cast('abcdefgh' as binary), VEC_FromText('[1,2]'))")
    add("SELECT id, VEC_DISTANCE_EUCLIDEAN(v, VEC_FromText('[1,1,1]')), VEC_DISTANCE_COSINE(b, VEC_FromText('[1,1,1]')) FROM fx ORDER BY id")
    add("SELECT VEC_DISTANCE_EUCLIDEAN(s, v) FROM fx")
    add("SELECT VEC_DISTANCE_EUCLIDEAN(t, v) FROM fx")
    add("SELECT VEC_DISTANCE_EUCLIDEAN(d, v) FROM fx")
    add("SELECT VEC_DISTANCE_EUCLIDEAN(VEC_FromText('[1]'))")
    # The forms the AI functions bind their answers in (CASE over hex literals).
    add("SELECT id, VEC_DISTANCE_COSINE(b, CASE id WHEN 1 THEN X'0000803f0000004000004040' ELSE X'000000000000803f00000000' END) FROM fx ORDER BY id")
    add("SELECT VEC_DISTANCE_COSINE(COALESCE(NULL, X'0000803f'), IF(1, X'0000803f', X'00000040'))")
    add("SELECT VEC_DISTANCE_EUCLIDEAN(CONCAT(X'0000803f', X'00000040'), b) FROM fx WHERE id = 2")
    # D. VEC_DISTANCE through the index.
    add("SELECT VEC_DISTANCE(VEC_FromText('[1,0.1]'), VEC_FromText('[1,0.1]'))")
    add("SELECT VEC_DISTANCE(v, v) FROM gn")
    add("SELECT id, VEC_DISTANCE(v, VEC_FromText('[1,0.1]')) d FROM gx ORDER BY id")
    add("SELECT id, VEC_DISTANCE(VEC_FromText('[1,0.1]'), v) d FROM ge ORDER BY id")
    add("SELECT id FROM ge ORDER BY VEC_DISTANCE_EUCLIDEAN(v, VEC_FromText('[0.9,0.2]')) LIMIT 3")
    add("SELECT id FROM gx ORDER BY VEC_DISTANCE_COSINE(v, VEC_FromText('[0.9,0.2]')) LIMIT 3")
    add("SELECT id FROM gx ORDER BY VEC_DISTANCE(v, VEC_FromText('[0.9,0.2]')) LIMIT 2")
    add("SELECT id, VEC_DISTANCE(v, VEC_FromText('[1,0]')) FROM gx WHERE id > 2 ORDER BY 2 LIMIT 2")
    # E. The VECTOR type: definitions.
    ddl = [
        ("t1", "CREATE TABLE t1 (id INT PRIMARY KEY, v VECTOR(3))"),
        ("t2", "CREATE TABLE t2 (id INT PRIMARY KEY, v VECTOR(3) NOT NULL, VECTOR INDEX (v))"),
        ("t3", "CREATE TABLE t3 (id INT PRIMARY KEY, v VECTOR(3) NOT NULL, VECTOR INDEX iv (v) m=8 distance=cosine)"),
        ("t4", "CREATE TABLE t4 (id INT PRIMARY KEY, v VECTOR(3) NOT NULL, VECTOR KEY (v) distance=euclidean m=200)"),
        ("t5", "CREATE TABLE t5 (id INT PRIMARY KEY, v VECTOR(3), VECTOR INDEX (v))"),
        ("t6", "CREATE TABLE t6 (id INT PRIMARY KEY, v VECTOR(3) NOT NULL, w VECTOR(3) NOT NULL, VECTOR INDEX (v), VECTOR INDEX(w))"),
        ("t7", "CREATE TABLE t7 (id INT PRIMARY KEY, v VARBINARY(12) NOT NULL, VECTOR INDEX (v))"),
        ("t8", "CREATE TABLE t8 (id INT PRIMARY KEY, v VECTOR(0))"),
        ("t9", "CREATE TABLE t9 (id INT PRIMARY KEY, v VECTOR(16384))"),
        ("t10", "CREATE TABLE t10 (id INT PRIMARY KEY, v VECTOR)"),
        ("t11", "CREATE TABLE t11 (id INT PRIMARY KEY, v VECTOR(3) NOT NULL, VECTOR INDEX (v, id))"),
        ("t12", "CREATE TABLE t12 (v VECTOR(3) NOT NULL, VECTOR INDEX (v))"),
        ("t13", "CREATE TABLE t13 (id INT PRIMARY KEY, v VECTOR(3) NOT NULL, VECTOR INDEX (v) M=2)"),
        ("t14", "CREATE TABLE t14 (id INT PRIMARY KEY, v VECTOR(3) NOT NULL, VECTOR INDEX (v) m=3)"),
        ("t15", "CREATE TABLE t15 (id INT PRIMARY KEY, v VECTOR(3) NOT NULL, VECTOR INDEX (v) distance=dot)"),
        ("t16", "CREATE TABLE t16 (id INT PRIMARY KEY, v VECTOR(3) NOT NULL, UNIQUE VECTOR INDEX (v))"),
        ("t17", "CREATE TABLE t17 (id INT PRIMARY KEY, v VECTOR(3) NOT NULL DEFAULT x'000000000000000000000000')"),
        ("t18", "CREATE TABLE t18 (id INT PRIMARY KEY, v VECTOR(3) NOT NULL, VECTOR INDEX (v) M=5 Distance=COSINE)"),
        ("t19", "CREATE TABLE t19 (id INT PRIMARY KEY, v VECTOR(3) NOT NULL, VECTOR INDEX (v) foo=1)"),
        ("t20", "CREATE TABLE t20 (id INT PRIMARY KEY, v VECTOR(3) NOT NULL, VECTOR INDEX (v) COMMENT 'hi' m=4)"),
        ("t21", "CREATE TABLE t21 (id INT PRIMARY KEY, v VECTOR(3) NOT NULL, VECTOR INDEX (v) m='12')"),
        ("t22", "CREATE TABLE t22 (id INT PRIMARY KEY, v VECTOR(3) NOT NULL, VECTOR INDEX (v) USING hnsw)"),
        ("t23", "CREATE TABLE t23 (id INT PRIMARY KEY, v VECTOR(3) NOT NULL, VECTOR INDEX (v(2)))"),
        ("t24", "CREATE TABLE t24 (id INT PRIMARY KEY, v VECTOR(3) NOT NULL, VECTOR INDEX (v DESC))"),
        ("t25", "CREATE TABLE t25 (id INT PRIMARY KEY, v VECTOR(2) DEFAULT x'00')"),
        ("t26", "CREATE TABLE t26 (id INT PRIMARY KEY, v VECTOR(2) DEFAULT (VEC_FromText('[1,2]')))"),
        ("t27", "CREATE TABLE t27 (id INT PRIMARY KEY, v VECTOR(2) DEFAULT 'abcdefgh')"),
        ("t28", "CREATE TABLE t28 (id INT PRIMARY KEY, v VECTOR(2) CHARACTER SET utf8mb4)"),
        ("t29", "CREATE TABLE t29 (id INT PRIMARY KEY, v VECTOR(2) NOT NULL, ft TEXT, FULLTEXT KEY (ft), KEY k(id), VECTOR INDEX (v) distance=cosine m=5 M=6)"),
        ("t30", "CREATE TABLE t30 (id INT PRIMARY KEY, v VECTOR(2) NOT NULL, VECTOR INDEX (v) M=1.5)"),
        ("t31", "CREATE TABLE t31 (id INT PRIMARY KEY, v VECTOR(2) NOT NULL, VECTOR INDEX (v) M='abc')"),
        ("t32", "CREATE TABLE t32 (id INT PRIMARY KEY, v VECTOR(2) NOT NULL, VECTOR INDEX (v) m=1 foo=1)"),
        ("t33", "CREATE TABLE t33 (id INT PRIMARY KEY, v VECTOR(2) NOT NULL, VECTOR INDEX (v) distance=cosine distance=euclidean)"),
        ("t34", "CREATE TABLE t34 (id INT, v VECTOR(2), VECTOR INDEX (v) m=1)"),
        ("t35", "CREATE TABLE t35 (id INT, v VECTOR(2) NOT NULL, VECTOR INDEX (v) m=4 COMMENT 'c' IGNORED distance=cosine)"),
        ("t36", "CREATE TABLE t36 (id INT, v VECTOR(2) NOT NULL, VECTOR INDEX (v) m=-1)"),
        ("t37", "CREATE TABLE t37 (id INT, v VECTOR(2) NOT NULL, VECTOR INDEX (v) m 8)"),
        ("t38", "CREATE TABLE t38 (id INT, v VECTOR(2) NOT NULL, VECTOR INDEX (v) distance=\"cosine\")"),
        ("t39", "CREATE TABLE t39 (id INT, v VECTOR(2) NOT NULL, VECTOR INDEX (v) m=default)"),
        ("t40", "CREATE TABLE t40 (id INT, v VECTOR(2) NOT NULL, VECTOR INDEX (v) M=08)"),
        ("t41", "CREATE TABLE t41 (id INT, v VECTOR(2) NOT NULL, VECTOR INDEX (v)) PARTITION BY HASH(id) PARTITIONS 2"),
        ("t42", "CREATE TABLE t42 (id INT PRIMARY KEY, v VECTOR(1) DEFAULT x'0000803F', w VECTOR(1) DEFAULT (VEC_FROMTEXT('[1]')), x VECTOR(1) DEFAULT (vec_fromtext(concat('[1', ']'))), t VARCHAR(10) DEFAULT (vec_totext(x'0000803f')), d DOUBLE DEFAULT (vec_distance_cosine(x'0000803f', x'0000803f')))"),
        ("t43", "CREATE TABLE t43 (id INT, v VECTOR(2) NOT NULL, VECTOR INDEX (v) IGNORED)"),
        ("t44", "CREATE TABLE t44 (id INT PRIMARY KEY, v VECTOR(2) NOT NULL, UNIQUE KEY (v), KEY k2 (v))"),
        ("t45", "CREATE TABLE t45 (id INT PRIMARY KEY, v vector(2) NOT NULL, vector key iv (v) distance=cosine)"),
    ]
    for name, sql in ddl:
        add(sql)
        add(f"SHOW CREATE TABLE {name}")
    add("CREATE TABLE t46 LIKE t3")
    add("SHOW CREATE TABLE t46")
    add("SELECT table_name, column_name, data_type, column_type, character_maximum_length, character_octet_length, numeric_precision, character_set_name, collation_name, column_default, is_nullable, column_key FROM information_schema.COLUMNS WHERE table_schema = DATABASE() AND table_name IN ('t1','t3','t17','t42') ORDER BY table_name, ordinal_position")
    add("SELECT table_name, index_name, non_unique, seq_in_index, column_name, collation, cardinality, sub_part, packed, nullable, index_type, comment, index_comment, ignored FROM information_schema.STATISTICS WHERE table_schema = DATABASE() AND table_name IN ('t3','t20','t35') ORDER BY table_name, index_name")
    add("SHOW INDEX FROM t3")
    add("SHOW COLUMNS FROM t3")
    add("SHOW FULL COLUMNS FROM t17")
    add("DESCRIBE t42")
    # F. ALTER and CREATE INDEX.
    add("CREATE TABLE a1 (id INT PRIMARY KEY, v VECTOR(3) NOT NULL, w VECTOR(3) NOT NULL, b VARBINARY(8))")
    for sql in [
        "ALTER TABLE a1 ADD VECTOR INDEX (v)",
        "SHOW CREATE TABLE a1",
        "ALTER TABLE a1 ADD VECTOR INDEX (w)",
        "ALTER TABLE a1 DROP INDEX v, ADD VECTOR INDEX (w) distance=cosine",
        "SHOW CREATE TABLE a1",
        "ALTER TABLE a1 RENAME INDEX w TO w2",
        "SHOW CREATE TABLE a1",
        "ALTER TABLE a1 MODIFY w VECTOR(3) NULL",
        "ALTER TABLE a1 MODIFY w VARBINARY(12) NOT NULL",
        "ALTER TABLE a1 MODIFY w VECTOR(4) NOT NULL",
        "SHOW CREATE TABLE a1",
        "ALTER TABLE a1 DROP INDEX w2",
        "CREATE VECTOR INDEX iv ON a1 (v) m=5 distance=cosine",
        "SHOW CREATE TABLE a1",
        "CREATE INDEX iv2 ON a1 (v)",
        "SHOW CREATE TABLE a1",
        "DROP INDEX iv2 ON a1",
        "ALTER TABLE a1 MODIFY b VECTOR(2)",
        "SHOW CREATE TABLE a1",
        "ALTER TABLE a1 DROP COLUMN v",
        "SHOW CREATE TABLE a1",
        "SHOW INDEX FROM a1",
    ]:
        add(sql)
    # G. Writes.
    add("CREATE TABLE w1 (id INT PRIMARY KEY, v VECTOR(2), s VARCHAR(20), b VARBINARY(8), d DOUBLE)")
    for setup, sql in [
        ("", "INSERT INTO w1 VALUES (1, NULL, 'abcdefgh', VEC_FromText('[1,2]'), 1.5)"),
        ("", "INSERT INTO w1 (id, v) VALUES (2, 1.5)"),
        ("", "INSERT INTO w1 (id, v) VALUES (3, NOW())"),
        ("", "INSERT INTO w1 (id, v) VALUES (4, 1e0)"),
        ("", "INSERT INTO w1 (id, v) SELECT 5, b FROM w1 WHERE id = 1"),
        ("", "INSERT INTO w1 (id, v) SELECT 6, s FROM w1 WHERE id = 1"),
        ("", "INSERT INTO w1 (id, v) SELECT 7, d FROM w1 WHERE id = 1"),
        ("", "INSERT INTO w1 (id, v) VALUES (8, 'a')"),
        ("", "UPDATE w1 SET v = 5 WHERE id = 99"),
        ("", "INSERT INTO w1 (id, v) VALUES (9, VEC_FromText('[1,2,3]'))"),
        ("", "INSERT INTO w1 (id, v) VALUES (10, x'0000805f00000000')"),
        ("", "INSERT INTO w1 (id, v) VALUES (11, x'0000807f00000000')"),
        ("", "INSERT INTO w1 (id, v) VALUES (12, x'0000c07f00000000')"),
        ("", "INSERT INTO w1 (id, v) VALUES (13, VEC_FromText('[1e19, 0]'))"),
        ("", "INSERT INTO w1 (id, v) VALUES (14, VEC_FromText('[1,'))"),
        ("", "INSERT INTO w1 (id, b) VALUES (15, VEC_FromText('[1,'))"),
        ("", "INSERT INTO w1 (id, b) VALUES (16, VEC_ToText(x'00'))"),
        ("", "INSERT INTO w1 (id, v) VALUES (17, 'abcdefghijkl')"),
        ("", "INSERT INTO w1 (id, v) VALUES (18, '[1,2]')"),
        ("", "INSERT INTO w1 (id, v) VALUES (19, x'0000803f00000040')"),
        ("SET sql_mode=''", "INSERT INTO w1 (id, v) VALUES (20, 12)"),
        ("SET sql_mode=''", "INSERT INTO w1 (id, v) VALUES (21, VEC_FromText('[1,2,3]'))"),
        ("SET sql_mode=''", "INSERT INTO w1 (id, v) VALUES (22, x'00')"),
        ("SET sql_mode=''", "INSERT INTO w1 (id, v) VALUES (23, VEC_FromText('[1,'))"),
        ("", "UPDATE w1 SET v = VEC_FromText('[3,4]') WHERE id = 1"),
        ("", "UPDATE w1 SET v = VEC_FromText('[3]') WHERE id = 1"),
        ("", "UPDATE w1 SET v = b WHERE id = 1"),
        ("", "INSERT INTO w1 (id, v) VALUES (24, repeat('a', 300))"),
        ("", "SELECT id, HEX(v), VEC_ToText(v), LENGTH(v) FROM w1 ORDER BY id"),
        ("", "SELECT id FROM w1 WHERE v = VEC_FromText('[1,2]') ORDER BY id"),
        ("", "SELECT VEC_ToText(v) FROM w1 ORDER BY v, id"),
    ]:
        add(sql, setup)
    add("CREATE TABLE w2 (id INT PRIMARY KEY, v VECTOR(2) NOT NULL, VECTOR INDEX (v) DISTANCE=cosine)")
    for sql in [
        "INSERT INTO w2 VALUES (1, VEC_FromText('[1,0]')), (2, VEC_FromText('[0,1]')), (3, VEC_FromText('[1,1]'))",
        "INSERT INTO w2 VALUES (4, NULL)",
        "UPDATE w2 SET v = VEC_FromText('[5,5]') WHERE id = 3",
        "REPLACE INTO w2 VALUES (2, VEC_FromText('[2,1]'))",
        "DELETE FROM w2 WHERE id = 1",
        "SELECT id, VEC_ToText(v) FROM w2 ORDER BY id",
        "SELECT id, VEC_DISTANCE(v, VEC_FromText('[1,0]')) FROM w2 ORDER BY id",
        "TRUNCATE TABLE w2",
        "SELECT COUNT(*) FROM w2",
    ]:
        add(sql)
    # H. ALTER on tables that hold rows, implicit
    # defaults, 1506 on every path, VEC_DISTANCE resolution.
    NS = "SET sql_mode=''"
    for setup, sql in [
        ("", "CREATE TABLE m1 (id INT PRIMARY KEY, b VARBINARY(8))"),
        ("", "INSERT INTO m1 VALUES (1, 'abc'), (2, x'0000c07f0000c07f'), (3, x'0000803f00000040'), (4, NULL)"),
        ("", "ALTER TABLE m1 MODIFY b VECTOR(2)"),
        ("", "SELECT id, HEX(b) FROM m1 ORDER BY id"),
        (NS, "ALTER TABLE m1 MODIFY b VECTOR(2)"),
        ("", "SELECT id, HEX(b) FROM m1 ORDER BY id"),
        ("", "CREATE TABLE m2 (id INT PRIMARY KEY, v VECTOR(3))"),
        ("", "INSERT INTO m2 VALUES (1, VEC_FromText('[1,2,3]')), (2, NULL)"),
        ("", "ALTER TABLE m2 MODIFY v VECTOR(4)"),
        ("", "SELECT id, HEX(v) FROM m2 ORDER BY id"),
        ("", "ALTER TABLE m2 MODIFY v VECTOR(2)"),
        ("", "SELECT id, HEX(v) FROM m2 ORDER BY id"),
        (NS, "ALTER TABLE m2 MODIFY v VECTOR(2)"),
        ("", "SELECT id, HEX(v) FROM m2 ORDER BY id"),
        ("", "CREATE TABLE m3 (id INT PRIMARY KEY, v VECTOR(2))"),
        ("", "INSERT INTO m3 VALUES (1, VEC_FromText('[1,2]')), (2, NULL)"),
        ("", "ALTER TABLE m3 MODIFY v VECTOR(2) NOT NULL"),
        ("", "SELECT id, HEX(v) FROM m3 ORDER BY id"),
        ("", "CREATE TABLE m4 (id INT PRIMARY KEY, v VECTOR(2))"),
        ("", "INSERT INTO m4 VALUES (1, VEC_FromText('[1,2]')), (2, VEC_FromText('[3,4]'))"),
        ("", "ALTER TABLE m4 MODIFY v VECTOR(2) NOT NULL"),
        ("", "ALTER TABLE m4 ADD VECTOR INDEX (v) DISTANCE=cosine"),
        ("", "SELECT id, HEX(v), VEC_DISTANCE(v, VEC_FromText('[1,0]')) FROM m4 ORDER BY id"),
        ("", "CREATE TABLE d1 (id INT PRIMARY KEY)"),
        ("", "INSERT INTO d1 VALUES (1), (2)"),
        ("", "ALTER TABLE d1 ADD COLUMN emb VECTOR(3) NOT NULL"),
        ("", "SELECT id, HEX(emb), VEC_ToText(emb) FROM d1 ORDER BY id"),
        ("", "ALTER TABLE d1 ADD VECTOR INDEX (emb)"),
        ("", "SELECT id, VEC_DISTANCE(emb, VEC_FromText('[1,1,1]')) FROM d1 ORDER BY id"),
        ("", "CREATE TABLE d2 (id INT PRIMARY KEY, v VECTOR(2) NOT NULL, w INT)"),
        ("", "INSERT IGNORE INTO d2 (id, w) VALUES (1, 5)"),
        ("", "INSERT INTO d2 (id, w) VALUES (2, 5)"),
        (NS, "INSERT INTO d2 (id, w) VALUES (3, 5)"),
        (NS, "INSERT INTO d2 VALUES (4, NULL, 1), (5, NULL, 2)"),
        ("", "INSERT IGNORE INTO d2 VALUES (6, NULL, 1)"),
        ("", "SELECT id, HEX(v) FROM d2 ORDER BY id"),
        ("", "CREATE TABLE d3 (id INT, v VECTOR(2) NOT NULL, VECTOR INDEX (v))"),
        ("", "ALTER TABLE d3 PARTITION BY HASH(id) PARTITIONS 2"),
        ("", "CREATE TABLE d4 (id INT, v VECTOR(2) NOT NULL) PARTITION BY HASH(id) PARTITIONS 2"),
        ("", "ALTER TABLE d4 ADD VECTOR INDEX (v)"),
        ("", "CREATE VECTOR INDEX iv ON d4 (v)"),
        ("", "SHOW CREATE TABLE d4"),
        ("", "CREATE TABLE g1 (id INT PRIMARY KEY, v VECTOR(2) NOT NULL, VECTOR INDEX (v) DISTANCE=cosine IGNORED)"),
        ("", "INSERT INTO g1 VALUES (1, VEC_FromText('[1,1]'))"),
        ("", "SELECT VEC_DISTANCE(v, VEC_FromText('[1,0]')) FROM g1"),
        ("", "CREATE TABLE G2 (id INT PRIMARY KEY, v VECTOR(2) NOT NULL, VECTOR INDEX (v) DISTANCE=cosine)"),
        ("", "CREATE TABLE g2 (id INT PRIMARY KEY, v VECTOR(2) NOT NULL, VECTOR INDEX (v))"),
        ("", "INSERT INTO G2 VALUES (1, VEC_FromText('[1,1]'))"),
        ("", "INSERT INTO g2 VALUES (1, VEC_FromText('[1,1]'))"),
        ("", "SELECT VEC_DISTANCE(v, VEC_FromText('[1,0]')) FROM G2"),
        ("", "SELECT VEC_DISTANCE(v, VEC_FromText('[1,0]')) FROM g2"),
        ("", "CREATE VIEW vg AS SELECT id, v AS w FROM G2"),
        ("", "SELECT VEC_DISTANCE(w, VEC_FromText('[1,0]')) FROM vg"),
        ("", "SELECT VEC_DISTANCE(x.w, VEC_FromText('[1,0]')) FROM (SELECT w FROM vg) x"),
        ("", "SELECT VEC_DISTANCE(v, VEC_FromText('[1,0]')) FROM (SELECT v FROM G2) x"),
        ("", "WITH c AS (SELECT v FROM G2) SELECT VEC_DISTANCE(v, VEC_FromText('[1,0]')) FROM c"),
        ("", "WITH RECURSIVE r(n, v) AS (SELECT 1, v FROM G2 UNION ALL SELECT n + 1, v FROM r WHERE n < 2) SELECT n, VEC_DISTANCE(v, VEC_FromText('[1,0]')) FROM r"),
        ("", "SELECT (SELECT VEC_DISTANCE(v, VEC_FromText('[1,0]')) FROM G2 WHERE G2.id = g2.id) FROM g2"),
        ("", "SELECT id FROM g2 WHERE id IN (SELECT id FROM G2 WHERE VEC_DISTANCE(v, VEC_FromText('[1,0]')) < 0.5)"),
        ("", "UPDATE g2 SET id = id WHERE VEC_DISTANCE(v, VEC_FromText('[1,0]')) > 0.5"),
        ("", "CREATE TABLE e1 (id INT PRIMARY KEY, v VECTOR(2), e ENUM('a','b'), s SET('x','y'), b BIT(8), y YEAR, j JSON)"),
        ("", "INSERT INTO e1 (id, e, s, b, y, j) VALUES (1, 'a', 'x', 1, 2020, '[1]')"),
        ("", "INSERT INTO e1 (id, v) SELECT 2, e FROM e1 WHERE id = 1"),
        ("", "INSERT INTO e1 (id, v) SELECT 3, s FROM e1 WHERE id = 1"),
        ("", "INSERT INTO e1 (id, v) SELECT 4, b FROM e1 WHERE id = 1"),
        ("", "INSERT INTO e1 (id, v) SELECT 5, y FROM e1 WHERE id = 1"),
        ("", "INSERT INTO e1 (id, v) SELECT 6, j FROM e1 WHERE id = 1"),
    ]:
        add(sql, setup)
    return out
