#!/usr/bin/env bash
# Counts what is left of the MariaDB backend, in three checks:
#   1. connections: code outside tests that opens a MariaDB connection or
#      holds a backend pool, and the names of the crates being removed;
#   2. schemas: the per-tenant catalog schema `t<tenant>_sprig`;
#   3. readers: SQL outside tests that reads a catalog table.
# Tests (tests/ directories, *tests.rs files and `#[cfg(test)] mod` blocks)
# are not counted. Reference servers in tests stay, so they never count.
#
# A hit can be allowed: ALLOW below names the file, a pattern its line must
# match and the reason (code that only looks like the backend: SprigDB's own
# clients, connections to a user's external database, engine names). An
# allowed hit isn't counted; --list shows it with its reason.
#
# Usage: deploy/ci/no-mariadb.sh [--list] [--report]
#   (default)  print each check's count; exit 1 when any check has a hit
#              (CI's test job runs it so)
#   --list     also print every hit as file:line: text, and the allowed ones
#   --report   exit 0 even with hits (a count to watch, not a gate)
#   --strict   accepted for older callers; the default does the same
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

LIST=0 STRICT=1
for a in "$@"; do
  case $a in
  --list) LIST=1 ;;
  --strict) STRICT=1 ;;
  --report) STRICT=0 ;;
  *)
    echo "usage: $0 [--list] [--report]" >&2
    exit 2
    ;;
  esac
done

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

# Files to scan: tracked and new files in a git checkout (less those deleted
# but not yet committed: awk stops at a missing file, and test code would then
# count), else every file (a copy of the tree without .git). Test code is
# left out.
files() { # files <path>...
  if git rev-parse --show-toplevel >/dev/null 2>&1; then
    git ls-files -co --exclude-standard -- "$@" | while IFS= read -r f; do
      if [[ -e $f ]]; then printf '%s\n' "$f"; fi
    done
  else
    for p in "$@"; do if [[ -e $p ]]; then find "$p" -type f; fi; done
  fi |
    grep -vE '\.(png|jpe?g|svg|ico|woff2?|lock|bin|gz|parquet|class|jar)$|/node_modules/|^deploy/ci/no-mariadb\.sh$' |
    grep -vE '(^|/)tests?/|tests?\.rs$|(^|/)benches/|/testdata/|/fixtures?/' || true
}

# In a Rust file, test code starts at a top-level `#[cfg(test)]` that opens
# a module. "<file> <line>" for each file that has one.
files crates | grep -E '\.rs$' >"$TMP/rs"
tr '\n' '\0' <"$TMP/rs" | xargs -0 awk '
  FNR == 1 { pending = 0 }
  /^#\[cfg\(test\)\]/ { pending = FNR; next }
  pending && /^#\[/ { next }
  pending && /^(pub(\([a-z]+\))? )?mod / { print FILENAME, pending; pending = 0; nextfile }
  { pending = 0 }' >"$TMP/cut" 2>/dev/null || true

scan() { # scan <pattern> <list file>: file:line:text for each hit outside test code
  tr '\n' '\0' <"$2" | xargs -0 grep -nIE "$1" -- 2>/dev/null |
    awk -v cut="$TMP/cut" '
      BEGIN { while ((getline l < cut) > 0) { split(l, p, " "); c[p[1]] = p[2] } }
      { split($0, h, ":"); if (!(h[1] in c) || h[2] + 0 < c[h[1]]) print }' || true
}

# ALLOW: <file><TAB><pattern its line must match (ERE)><TAB><reason>.
cat >"$TMP/allow" <<'ALLOW'
crates/sprig-auth/src/operator.rs	sprig-operator-(totp-seed|decoy)	key-derivation labels of operator TOTP seeds and the decoy verifier: renaming them would change derived secrets (SE1749)
crates/sprig-sinks/src/target/db/mysql.rs	.	the MySQL sink target: a connection to the user's own external database (SE1749)
crates/sprig-sinks/src/target/script.rs	mysql_async::(Pool|Conn)|get_conn\(	the script target's pool to the user's own external database (SE1749)
crates/sprigctl/src/check.rs	mysql_async::	sprigctl check's load: MySQL clients of SprigDB's own listener, like the shell
crates/sprig-engine/src/budget.rs	Pool::new\("engine\.	the engine's memory budget pools
crates/sprig-engine/src/txn/shared.rs	"sprig-txn-release"	an engine thread's name
crates/sprig-gateway/src/http/studio/ops.rs	x-sprig-operator	Studio's operator-session header, not the removed operator role
crates/sprig-vector/src/index.rs	`__sprig`	a doc comment: vector index names may not start with __sprig
crates/sprig-gateway/src/exec/inherit_tree.rs	_sprig`\.	engine_ctl answers nothing for a statement on a catalog schema's table (sprig-inherit's SQL may still name one); nothing reads MariaDB
crates/sprig-catalog/src/migrate.rs	.	TEMPORARY: the MariaDB migration runner, called only by sprig-ai's catalog methods (allowed above); it goes with them
crates/sprig-common/src/names.rs	t\{tenant\}_sprig|`t<tenant>_sprig`	SchemaName::Catalog: the names layer still turns a t<id>_sprig name in a message into ? (defence in depth); it goes with the names layer
crates/sprig-sql/src/rls/views.rs	__sprig_rls_	the policy views' doc example; the views stay with SE1741 (gateway-side text)
crates/sprig-ai/src/embedding/store.rs	.	TEMPORARY: sprig-ai's MariaDB catalog methods (the AI session's crate; it removes them when it returns, P3 slice 23)
crates/sprig-ai/src/retrieval/store.rs	.	TEMPORARY: sprig-ai's MariaDB catalog methods (the AI session's crate; it removes them when it returns, P3 slice 23)
crates/sprig-ai/src/eval/probes.rs	t[0-9]+_sprig	redaction probes: a made-up schema name the assistant must not repeat
crates/sprig-ai/evals/admin.toml	t[0-9]+_sprig	an eval case: a made-up schema name the assistant must not leak
ALLOW

total=0
report() { # report <name> <hits file>: allowed hits are split off, the rest counted
  local n nf
  awk -F'\t' -v allow="$TMP/allow" -v out="$2.allowed" '
    BEGIN { while ((getline l < allow) > 0) { split(l, a, "\t"); n++; af[n] = a[1]; ap[n] = a[2]; ar[n] = a[3] } }
    { line = $0; f = line; sub(/:.*/, "", f); t = line; sub(/^[^:]*:[0-9]+:/, "", t)
      for (i = 1; i <= n; i++) if (f == af[i] && t ~ ap[i]) { print line "  [allowed: " ar[i] "]" > out; next }
      print }' "$2" >"$2.left"
  touch "$2.allowed"
  n=$(wc -l <"$2.left" | tr -d ' ')
  nf=$(cut -d: -f1 "$2.left" | sort -u | sed '/^$/d' | wc -l | tr -d ' ')
  printf '%-12s %6s lines in %5s files (%s allowed)\n' "$1" "$n" "$nf" "$(wc -l <"$2.allowed" | tr -d ' ')"
  if [[ $LIST == 1 ]]; then sed 's/^/    /' "$2.left"; sed 's/^/    /' "$2.allowed"; fi
  total=$((total + n))
}

grep -E '^crates/[^/]+/src/' "$TMP/rs" >"$TMP/src" || true

# 1. Connections, backend pools, and the names of the crates being removed.
#    Clients of SprigDB itself (the shell, the test kit) are not backends.
conn='mysql_async::(Pool|Conn|Opts|OptsBuilder)|get_conn\(|\bPool::new\(|\b(ctl_pool|catalog_pool|pool_of|RegistryPools|CatalogEndpoint|BackendSession|Backends)\b'
removed='sprig[-_](binlog|txn|cluster|mover|provision|balancer|agent|operator)\b'
files Cargo.toml crates deploy charts .github |
  grep -vE '^crates/sprig-(binlog|txn|cluster|mover|provision|balancer|agent|operator)/' >"$TMP/all"
{
  scan "$conn" "$TMP/src" | grep -vE '^crates/sprig-shell/src/native\.rs:|^crates/sprig-testkit/' || true
  scan "$removed" "$TMP/all"
} | sort -u >"$TMP/h1"
report connections "$TMP/h1"

# 2. The per-tenant catalog schema.
schema='t\{[a-z_]*\}_sprig|t[0-9]+_sprig\b|_sprig`|Name::Catalog|SchemaName::catalog|"sprig_ctl"'
files crates deploy charts tools | grep -vE '\.md$' >"$TMP/sch"
scan "$schema" "$TMP/sch" | sort -u >"$TMP/h2"
report schemas "$TMP/h2"

# 3. SQL that reads a catalog table.
reader='(FROM|JOIN|INTO|UPDATE)[^;]*`?(t\{|t[0-9]+_sprig|__sprig_(docs|qo|xo|redo|rls)|inherited_defs|inherit_refs|group_members|table_groups|sink_dead_letters|shares\b)'
scan "$reader" "$TMP/src" | sort -u >"$TMP/h3"
report readers "$TMP/h3"

if [[ $STRICT == 1 && $total -gt 0 ]]; then
  echo "MariaDB backend code is left (run with --list to see it; allow a true non-backend hit in ALLOW with its reason)" >&2
  exit 1
fi
exit 0
