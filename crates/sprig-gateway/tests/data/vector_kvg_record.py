#!/usr/bin/env python3
"""Records the answers of a reference Redis 8 and Neo4j for vector_kvg_live.rs.

Black-box only: the cases below run on a `redis:8-alpine` and a
`neo4j:2026.10.1-community` container and their replies are written to
vector_kvg_redis8.json and vector_kvg_neo4j.json beside this file. The
standard library only (a small RESP client; Neo4j's HTTP API).

    python3 -I vector_kvg_record.py <redis port> <neo4j http port> <neo4j password>

Each Redis step has `args` (a vector is {"f32": [...]} or {"f64": [...]}),
a `check` (how the live test compares) and the recorded `reply`. Checks:
exact, search (an FT.SEARCH reply, documents in order), search_unordered,
info (the keys of FT.INFO the test compares), set (an array in any order),
skip (setup). Each Neo4j step has `q`, a `check` (rows, unordered, error,
skip) and the recorded `reply` ({columns, rows} or {error, message}).
"""
import base64
import json
import os
import socket
import struct
import sys
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))


class Resp:
    def __init__(self, port, resp3=False):
        self.s = socket.create_connection(("127.0.0.1", port))
        self.f = self.s.makefile("rb")
        if resp3:
            self.cmd(["HELLO", "3"])

    def cmd(self, args):
        out = b"*%d\r\n" % len(args)
        for a in args:
            a = encode(a)
            out += b"$%d\r\n%s\r\n" % (len(a), a)
        self.s.sendall(out)
        return self.read()

    def read(self):
        line = self.f.readline()
        t, rest = line[:1], line[1:-2]
        if t == b"+":
            return rest.decode()
        if t == b"-":
            return {"error": rest.decode()}
        if t in (b":", b"("):
            return int(rest)
        if t == b"$":
            n = int(rest)
            if n < 0:
                return None
            d = self.f.read(n + 2)[:-2]
            try:
                return d.decode()
            except UnicodeDecodeError:
                return {"bytes": d.hex()}
        if t in (b"*", b"~", b">"):
            n = int(rest)
            return None if n < 0 else [self.read() for _ in range(n)]
        if t == b"%":
            return {"map": [[self.read(), self.read()] for _ in range(int(rest))]}
        if t == b"_":
            return None
        if t == b",":
            return {"double": rest.decode()}
        if t == b"#":
            return rest == b"t"
        raise ValueError(line)


def encode(a):
    if isinstance(a, dict) and "f32" in a:
        return struct.pack("<%df" % len(a["f32"]), *a["f32"])
    if isinstance(a, dict) and "f64" in a:
        return struct.pack("<%dd" % len(a["f64"]), *a["f64"])
    if isinstance(a, str):
        return a.encode()
    return str(a).encode()


def f32(*x):
    return {"f32": list(x)}


def f64(*x):
    return {"f64": list(x)}


def knn(idx, q, k=10, filt="*", extra=(), score="s", field="v"):
    return ["FT.SEARCH", idx, f"{filt}=>[KNN {k} @{field} $q AS {score}]", "PARAMS", "2", "q", q,
            *extra, "DIALECT", "2"]


L2 = "SCHEMA v VECTOR HNSW 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2 g TAG SEPARATOR | n NUMERIC SORTABLE t TEXT".split()

REDIS = [
    (["FLUSHDB"], "skip"),
    (["FT.DROPINDEX", "vk_i"], "skip"),
    (["FT.DROPINDEX", "vk_c"], "skip"),
    (["FT.DROPINDEX", "vk_p"], "skip"),
    (["FT.DROPINDEX", "vk_d"], "skip"),
    (["FT.CREATE", "vk_i", "ON", "HASH", "PREFIX", "1", "vk:", *L2], "exact"),
    (["FT.CREATE", "vk_i", *L2], "exact"),
    (["HSET", "vk:1", "v", f32(1, 0), "g", "x|y", "n", "1", "t", "alpha one"], "exact"),
    (["HSET", "vk:2", "v", f32(2, 0), "g", "y", "n", "2"], "exact"),
    (["HSET", "vk:3", "v", f32(3, 0), "g", "z", "n", "3"], "exact"),
    (["HSET", "vk:4", "v", f32(4, 0.5), "g", "x", "n", "4"], "exact"),
    (["HSET", "vk:5", "v", f32(5, 0.25), "g", "Z", "n", "5"], "exact"),
    (["HSET", "vk:6", "v", f32(1)], "exact"),
    (["HSET", "vk:7", "v", f32(0.5, 0), "n", "notanumber"], "exact"),
    (["HSET", "vk:8", "g", "x", "n", "8"], "exact"),
    (["HSET", "other:1", "v", f32(0, 0)], "exact"),
    (["SET", "vk:9", "a string"], "exact"),
    (knn("vk_i", f32(0, 0), extra=("SORTBY", "s")), "search"),
    (knn("vk_i", f32(0, 0), extra=("SORTBY", "s", "RETURN", "1", "s")), "search"),
    (knn("vk_i", f32(0, 0)), "search_unordered"),
    (knn("vk_i", f32(0, 0), k=3, extra=("SORTBY", "s", "RETURN", "2", "s", "n")), "search"),
    (knn("vk_i", f32(0, 0), k=3, extra=("SORTBY", "n", "DESC", "RETURN", "2", "s", "n")), "search"),
    (knn("vk_i", f32(0, 0), extra=("SORTBY", "s", "LIMIT", "1", "2", "RETURN", "1", "s")), "search"),
    (knn("vk_i", f32(0, 0), extra=("SORTBY", "s", "LIMIT", "0", "0")), "exact"),
    (knn("vk_i", f32(0, 0), extra=("SORTBY", "s", "NOCONTENT")), "search"),
    (knn("vk_i", f32(2.2, 0), k=2, extra=("SORTBY", "s", "RETURN", "1", "s")), "search"),
    (knn("vk_i", f32(0, 0), k=0), "exact"),
    (knn("vk_i", f32(0, 0), k=2, score="dist", extra=("SORTBY", "dist", "RETURN", "1", "dist")), "search"),
    (["FT.SEARCH", "vk_i", "*=>[KNN 2 @v $q]", "PARAMS", "2", "q", f32(0, 0), "SORTBY", "__v_score",
      "RETURN", "1", "__v_score", "DIALECT", "2"], "search"),
    (["FT.SEARCH", "vk_i", "*=>[KNN $K @v $q EF_RUNTIME 50 AS s]", "PARAMS", "4", "q", f32(0, 0), "K", "2",
      "SORTBY", "s", "RETURN", "1", "s", "DIALECT", "2"], "search"),
    (knn("vk_i", f32(0, 0), filt="(@g:{x})", extra=("SORTBY", "s", "RETURN", "1", "s")), "search"),
    (knn("vk_i", f32(0, 0), filt="(@g:{x|z})", extra=("SORTBY", "s", "RETURN", "1", "s")), "search"),
    (knn("vk_i", f32(0, 0), filt="(-@g:{x})", extra=("SORTBY", "s", "RETURN", "1", "s")), "search"),
    (knn("vk_i", f32(0, 0), filt="(@g:{x} @n:[2 +inf])", extra=("SORTBY", "s", "RETURN", "1", "s")), "search"),
    (knn("vk_i", f32(0, 0), filt="(@g:{y} | @n:[(4 5])", extra=("SORTBY", "s", "RETURN", "1", "s")), "search"),
    (knn("vk_i", f32(0, 0), filt="(@n:[-inf (3])", extra=("SORTBY", "s", "RETURN", "1", "s")), "search"),
    (knn("vk_i", f32(0, 0), filt="((@g:{x}|@g:{z}) -@n:[4 4])", extra=("SORTBY", "s", "RETURN", "1", "s")), "search"),
    (knn("vk_i", f32(0, 0), filt="(@g:{X})", extra=("SORTBY", "s", "RETURN", "1", "s")), "search"),
    (knn("vk_i", f32(0, 0), filt="(@g:{zz})"), "exact"),
    (["FT.SEARCH", "vk_i", "(@n:[$lo $hi])=>[KNN 10 @v $q AS s]", "PARAMS", "6", "q", f32(0, 0), "lo", "2",
      "hi", "4", "SORTBY", "s", "RETURN", "1", "s", "DIALECT", "2"], "search"),
    (["FT.SEARCH", "vk_i", "@g:{x}", "NOCONTENT"], "search_unordered"),
    (["FT.SEARCH", "vk_i", "*", "NOCONTENT", "LIMIT", "0", "100"], "search_unordered"),
    (["FT.SEARCH", "vk_i", "@n:[1 3]", "SORTBY", "n", "DESC", "RETURN", "1", "n"], "search"),
    (["FT.SEARCH", "vk_i", "@n:[1 3]", "LIMIT", "0", "0"], "exact"),
    # Errors.
    (knn("vk_i", f32(0, 0), extra=("SORTBY", "zz")), "exact"),
    (["FT.SEARCH", "vk_i", "*=>[KNN 3 @v $q AS s]", "PARAMS", "2", "q", f32(0, 0)], "exact"),
    (["FT.SEARCH", "vk_i", "*=>[KNN 3 @v $q AS s]", "DIALECT", "2"], "exact"),
    (["FT.SEARCH", "vk_i", "*=>[KNN 3 @v $q AS s]", "PARAMS", "3", "q", f32(0, 0), "DIALECT", "2"], "exact"),
    (knn("vk_i", f32(1)), "exact"),
    (knn("vk_i", f32(0, 0), field="zz"), "exact"),
    (knn("vk_i", f32(0, 0), field="g"), "exact"),
    (knn("vk_i", f32(0, 0), k=-1), "exact"),
    (["FT.SEARCH", "nosuch", "*"], "exact"),
    (["FT.INFO", "nosuch"], "exact"),
    (["FT.DROPINDEX", "nosuch"], "exact"),
    (["FT.CREATE", "vk_e1", "SCHEMA", "v", "VECTOR", "FLAT", "5", "TYPE", "FLOAT32", "DIM", "3", "DISTANCE_METRIC"], "exact"),
    (["FT.CREATE", "vk_e2", "SCHEMA", "v", "VECTOR", "IVF", "6", "TYPE", "FLOAT32", "DIM", "3", "DISTANCE_METRIC", "L2"], "exact"),
    (["FT.CREATE", "vk_e3", "SCHEMA", "v", "VECTOR", "FLAT", "8", "TYPE", "FLOAT32", "DIM", "3", "DISTANCE_METRIC", "L2"], "exact"),
    (["FT.CREATE", "vk_e4", "SCHEMA", "v", "VECTOR", "FLAT", "6", "TYPE", "INT4", "DIM", "3", "DISTANCE_METRIC", "L2"], "exact"),
    (["FT.CREATE", "vk_e5", "SCHEMA", "v", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32", "DIM", "x", "DISTANCE_METRIC", "L2"], "exact"),
    (["FT.CREATE", "vk_e6", "SCHEMA", "v", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32", "DIM", "0", "DISTANCE_METRIC", "L2"], "exact"),
    (["FT.CREATE", "vk_e7", "SCHEMA", "v", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32", "DIM", "3", "DISTANCE_METRIC", "XX"], "exact"),
    (["FT.CREATE", "vk_e8", "SCHEMA", "v", "VECTOR", "FLAT", "4", "TYPE", "FLOAT32", "DIM", "3"], "exact"),
    (["FT.CREATE", "vk_e9", "SCHEMA", "v", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32", "DIM", "3", "DISTANCE_METRIC", "L2", "v", "TAG"], "exact"),
    (["FT.CREATE", "vk_e10", "SCHEMA", "v", "FOO"], "exact"),
    (["FT.INFO", "vk_i"], "info"),
    # Cosine and inner product over the same keys, and FLOAT64.
    (["FT.CREATE", "vk_c", "PREFIX", "1", "vc:", "SCHEMA", "v", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32", "DIM", "3",
      "DISTANCE_METRIC", "COSINE"], "exact"),
    (["FT.CREATE", "vk_p", "PREFIX", "1", "vc:", "SCHEMA", "v", "VECTOR", "HNSW", "6", "TYPE", "FLOAT32", "DIM", "3",
      "DISTANCE_METRIC", "IP"], "exact"),
    (["HSET", "vc:1", "v", f32(0.3, 0.1, 0.7)], "exact"),
    (["HSET", "vc:2", "v", f32(-0.2, 0.9, 0.15)], "exact"),
    (["HSET", "vc:3", "v", f32(0.6, 0.6, 0.1)], "exact"),
    (knn("vk_c", f32(0.31, 0.2, 0.5), extra=("SORTBY", "s", "RETURN", "1", "s")), "search"),
    (knn("vk_p", f32(0.31, 0.2, 0.5), extra=("SORTBY", "s", "RETURN", "1", "s")), "search"),
    (["FT.CREATE", "vk_d", "PREFIX", "1", "vd:", "SCHEMA", "v", "VECTOR", "FLAT", "6", "TYPE", "FLOAT64", "DIM", "2",
      "DISTANCE_METRIC", "L2"], "exact"),
    (["HSET", "vd:1", "v", f64(0.1, 0.2)], "exact"),
    (["HSET", "vd:2", "v", f64(1.5, -2.25)], "exact"),
    (["HSET", "vd:3", "v", f32(1, 1)], "exact"),
    (knn("vk_d", f64(1, 1), extra=("SORTBY", "s", "RETURN", "1", "s")), "search"),
    # Databases: indexes only on db 0; another database searches db 0.
    (["SELECT", "1"], "exact"),
    (["FT.CREATE", "vk_x", "SCHEMA", "v", "TAG"], "exact"),
    (knn("vk_i", f32(0, 0), k=2, extra=("SORTBY", "s", "RETURN", "1", "s")), "search"),
    (["SELECT", "0"], "exact"),
    (["FT._LIST"], "set"),
    # Writes are seen at once; FLUSHDB keeps the index.
    (["HSET", "vk:5", "v", f32(0, 0)], "exact"),
    (["DEL", "vk:1"], "exact"),
    (knn("vk_i", f32(0, 0), k=3, extra=("SORTBY", "s", "RETURN", "1", "s")), "search"),
    (["FT.DROPINDEX", "vk_c"], "exact"),
    (["FT.DROPINDEX", "vk_i", "DD"], "exact"),
    (["KEYS", "vk:*"], "set"),
    (["FT._LIST"], "set"),
    (["FLUSHDB"], "exact"),
    (["FT._LIST"], "set"),
    (knn("vk_p", f32(0.31, 0.2, 0.5)), "exact"),
    (["FT.DROPINDEX", "vk_p"], "exact"),
    (["FT.DROPINDEX", "vk_d"], "exact"),
]

NEO = [
    ("MATCH (n:VkDoc) DETACH DELETE n", "skip"),
    ("MATCH (n:VkOther) DETACH DELETE n", "skip"),
    ("DROP INDEX vk_emb IF EXISTS", "skip"),
    ("DROP INDEX vk_emb2 IF EXISTS", "skip"),
    ("DROP INDEX vk_r IF EXISTS", "skip"),
    ("DROP INDEX vk_rel IF EXISTS", "skip"),
    ("CREATE VECTOR INDEX vk_emb IF NOT EXISTS FOR (n:VkDoc) ON n.v OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}", "rows"),
    ("CREATE VECTOR INDEX vk_emb2 FOR (n:VkDoc) ON (n.w) OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'euclidean'}}", "rows"),
    ("CREATE VECTOR INDEX vk_emb IF NOT EXISTS FOR (n:VkDoc) ON n.v OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}", "rows"),
    ("CREATE INDEX vk_r FOR (n:VkDoc) ON (n.v)", "rows"),
    ("CREATE VECTOR INDEX vk_rel FOR ()-[r:VK_R]-() ON r.v OPTIONS {indexConfig: {`vector.dimensions`: 3}}", "rows"),
    ("CREATE (:VkDoc {id:1, v:[0.3,0.1,0.7], w:[1.0,0.0,0.0]}), (:VkDoc {id:2, v:[-0.2,0.9,0.15], w:[0.0,2.0,0.0]}), (:VkDoc {id:3, v:[0.0,0.0,0.0], w:[3.0,0.0,0.0]}), (:VkDoc {id:4, v:[1,2], w:'x'}), (:VkDoc {id:5, v:[1,2,3]}), (:VkDoc {id:6, v:'str'}), (:VkDoc {id:7, v:[0.6,0.6,0.1]}), (:VkOther {id:8, v:[0.3,0.1,0.7]})", "rows"),
    ("CALL db.awaitIndexes()", "skip"),
    ("CALL db.index.vector.queryNodes('vk_emb', 10, [0.31,0.2,0.5]) YIELD node, score RETURN node.id AS id, score", "rows"),
    ("CALL db.index.vector.queryNodes('vk_emb2', 10, [0.0,0.0,0.0]) YIELD node, score RETURN node.id, score", "rows"),
    ("CALL db.index.vector.queryNodes('vk_emb2', 2, [0.5,0.0,0.0])", "rows"),
    ("CALL db.index.vector.queryNodes('vk_emb', 2, [0.31,0.2,0.5]) YIELD node AS n, score AS s WHERE s > 0.98 RETURN n.id, s", "rows"),
    ("UNWIND [[1,0,0],[0,1,0]] AS q CALL db.index.vector.queryNodes('vk_emb2', 1, q) YIELD node RETURN node.id", "rows"),
    ("MATCH (m:VkDoc {id: 7}) CALL db.index.vector.queryNodes('vk_emb', 2, m.v) YIELD node, score RETURN m.id, node.id, score", "rows"),
    ("CALL db.index.vector.queryNodes('vk_emb', 2, [0.31,0.2]) YIELD node RETURN node", "error"),
    ("CALL db.index.vector.queryNodes('nosuch', 2, [0.31,0.2,0.1]) YIELD node RETURN node", "error"),
    ("CALL db.index.vector.queryNodes('vk_r', 2, [0.31,0.2,0.1]) YIELD node RETURN node", "error"),
    ("CALL db.index.vector.queryNodes('vk_rel', 2, [0.31,0.2,0.1]) YIELD node RETURN node", "error"),
    ("CALL db.index.vector.queryNodes('vk_emb', 0, [0.31,0.2,0.1]) YIELD node RETURN node", "error"),
    ("CALL db.index.vector.queryNodes('vk_emb', 2, [0.0,0.0,0.0]) YIELD node RETURN node", "error"),
    ("CALL db.index.vector.queryNodes('vk_emb', 2, null) YIELD node RETURN node", "error"),
    ("CALL db.index.vector.queryNodes('vk_emb', 2, 'x') YIELD node RETURN node", "error"),
    ("CALL db.index.vector.queryNodes('vk_emb', 2.5, [1,0,0]) YIELD node RETURN node", "error"),
    ("CALL db.index.vector.queryNodes('vk_emb', 2, [1,0,0], 3) YIELD node RETURN node", "error"),
    ("CREATE VECTOR INDEX vk_emb FOR (n:VkDoc) ON n.v OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}", "error"),
    ("CREATE VECTOR INDEX vk_emb3 FOR (n:VkDoc) ON n.v OPTIONS {indexConfig: {`vector.dimensions`: 4}}", "error"),
    ("CREATE VECTOR INDEX vk_bad FOR (n:VkB) ON n.v OPTIONS {indexConfig: {`vector.dimensions`: 0}}", "error"),
    ("CREATE VECTOR INDEX vk_bad FOR (n:VkB) ON n.v OPTIONS {indexConfig: {`vector.dimensions`: 5000}}", "error"),
    ("CREATE VECTOR INDEX vk_bad FOR (n:VkB) ON n.v OPTIONS {indexConfig: {`vector.similarity_function`: 'dot'}}", "error"),
    ("CREATE VECTOR INDEX vk_bad FOR (n:VkB) ON n.v OPTIONS {indexConfig: {`vector.dimensions`: 2.0}}", "error"),
    ("CREATE VECTOR INDEX vk_bad FOR (n:VkB) ON n.v OPTIONS {indexConfig: {`vector.bogus`: 1}}", "error"),
    ("CREATE VECTOR INDEX vk_bad FOR (n:VkB) ON (n.a, n.b) OPTIONS {indexConfig: {`vector.dimensions`: 2}}", "error"),
    ("MATCH (d:VkDoc {id: 2}) SET d.v = [0.31, 0.2, 0.5]", "rows"),
    ("MATCH (d:VkDoc {id: 1}) REMOVE d:VkDoc", "rows"),
    ("CALL db.index.vector.queryNodes('vk_emb', 3, [0.31,0.2,0.5]) YIELD node, score RETURN node.id, score", "rows"),
    ("SHOW VECTOR INDEXES YIELD name, type, entityType, labelsOrTypes, properties, state WHERE name STARTS WITH 'vk_' RETURN *", "rows"),
    ("DROP INDEX vk_emb2", "rows"),
    ("DROP INDEX vk_emb2", "error"),
    ("DROP INDEX vk_emb2 IF EXISTS", "rows"),
    ("SHOW VECTOR INDEXES YIELD name WHERE name STARTS WITH 'vk_' RETURN name ORDER BY name", "rows"),
    ("SHOW INDEXES YIELD name, type WHERE name STARTS WITH 'vk_' RETURN name, type ORDER BY name", "rows"),
    ("DROP INDEX vk_emb", "rows"),
    ("DROP INDEX vk_rel", "rows"),
    ("DROP INDEX vk_r", "rows"),
]


def neo(port, pw, q):
    body = json.dumps({"statements": [{"statement": q, "resultDataContents": ["row"]}]}).encode()
    auth = "Basic " + base64.b64encode(f"neo4j:{pw}".encode()).decode()
    req = urllib.request.Request(f"http://127.0.0.1:{port}/db/neo4j/tx/commit", body,
                                 {"Content-Type": "application/json", "Authorization": auth})
    with urllib.request.urlopen(req) as r:
        d = json.load(r)
    if d["errors"]:
        e = d["errors"][0]
        return {"error": e["code"], "message": e["message"]}
    res = d["results"][0]
    return {"columns": res["columns"], "rows": [x["row"] for x in res["data"]]}


def main():
    rport, nport, pw = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
    r = Resp(rport)
    out = [{"args": a, "check": c, "reply": r.cmd(a)} for a, c in REDIS]
    with open(os.path.join(HERE, "vector_kvg_redis8.json"), "w") as f:
        json.dump({"server": "redis:8-alpine", "steps": out}, f, indent=1)
    out = [{"q": q, "check": c, "reply": neo(nport, pw, q)} for q, c in NEO]
    with open(os.path.join(HERE, "vector_kvg_neo4j.json"), "w") as f:
        json.dump({"server": "neo4j:2026.10.1-community", "steps": out}, f, indent=1)


if __name__ == "__main__":
    main()
