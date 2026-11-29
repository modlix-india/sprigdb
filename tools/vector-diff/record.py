"""Records MariaDB 11.8's answers to cases.py, run against a mariadb:11.8
container used as a black box (named vecsql-maria, root password vecsql):

    python3 -I tools/vector-diff/record.py crates/sprig-gateway/tests/data/vector_sql_mariadb.json

crates/sprig-gateway/tests/vector_sql_live.rs runs the recorded cases on a
live gateway's MariaDB port and compares rows, errors and warnings. Output: JSON, one object per case:
{"id", "setup", "sql", "rows": [[text|null]] | null, "error": [code, msg] | null,
 "warnings": [[level, code, msg]]}. Values are as `mariadb -B` prints them
(\\n, \\t, \\0, \\\\ escaped), NULL as null."""
import json, subprocess, sys
sys.path.insert(0, __file__.rsplit('/', 1)[0])
from cases import FIXTURE, cases

DB = "vecdiff"
MARK = "@@vec-sql-mark@@"

def run(script):
    p = subprocess.run(["docker", "exec", "-i", "vecsql-maria", "mariadb", "-uroot", "-pvecsql", "-N", "-B", "-n", "--force", DB],
                       input=script, capture_output=True, text=True)
    return p.stdout, p.stderr

def main(out_path):
    subprocess.run(["docker", "exec", "-i", "vecsql-maria", "mariadb", "-uroot", "-pvecsql", "-e",
                    f"DROP DATABASE IF EXISTS {DB}; CREATE DATABASE {DB}"], check=True)
    o, e = run(";\n".join(FIXTURE) + ";\n")
    assert not e.strip(), e
    res = []
    for cid, setup, sql in cases():
        script = (setup + ";\n" if setup else "") + sql + ";\nSELECT '" + MARK + "';\nSHOW WARNINGS;\n"
        o, e = run(script)
        head, _, tail = o.partition(MARK + "\n")
        err = None
        for line in e.splitlines():
            if line.startswith("ERROR "):
                code = int(line.split()[1])
                msg = line.split(": ", 1)[1] if ": " in line else ""
                err = [code, msg]
        rows = None
        if err is None:
            rows = [[None if v == "NULL" else v for v in l.split("\t")] for l in head.splitlines()]
        warns = [l.split("\t", 2) for l in tail.splitlines() if l]
        warns = [[w[0], int(w[1]), w[2]] for w in warns]
        res.append({"id": cid, "setup": setup, "sql": sql, "rows": rows, "error": err, "warnings": warns})
    with open(out_path, "w") as f:
        json.dump({"server": "mariadb:11.8 (11.8.9)", "fixture": FIXTURE, "cases": res}, f, indent=0)
    print(len(res), "cases recorded")

if __name__ == "__main__":
    main(sys.argv[1])
