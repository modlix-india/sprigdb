#!/usr/bin/env bash
# Counts what is left of the MariaDB backend, in three checks:
#   1. connections: code outside tests that opens a MariaDB connection or
#      holds a backend pool, and the names of the crates being removed;
#   2. schemas: the per-tenant catalog schema `t<tenant>_sprig`;
#   3. readers: SQL outside tests that reads a catalog table.
# Tests (tests/ directories, *tests.rs files and `#[cfg(test)] mod` blocks)
# are not counted. Reference servers in tests stay, so they never count.
#
# Usage: deploy/ci/no-mariadb.sh [--list] [--strict]
#   (default)  print each check's count of lines and files; exit 0
#   --list     also print every hit as file:line: text
#   --strict   exit 1 when any check has a hit (for CI, once the removal ends)
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

LIST=0 STRICT=0
for a in "$@"; do
  case $a in
  --list) LIST=1 ;;
  --strict) STRICT=1 ;;
  *)
    echo "usage: $0 [--list] [--strict]" >&2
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

total=0
report() { # report <name> <hits file>
  local n nf
  n=$(wc -l <"$2" | tr -d ' ')
  nf=$(cut -d: -f1 "$2" | sort -u | sed '/^$/d' | wc -l | tr -d ' ')
  printf '%-12s %6s lines in %5s files\n' "$1" "$n" "$nf"
  if [[ $LIST == 1 ]]; then sed 's/^/    /' "$2"; fi
  total=$((total + n))
}

grep -E '^crates/[^/]+/src/' "$TMP/rs" >"$TMP/src" || true

# 1. Connections, backend pools, and the names of the crates being removed.
#    Clients of SprigDB itself (the shell, the test kit) are not backends.
conn='mysql_async::(Pool|Conn|Opts|OptsBuilder)|get_conn\(|Pool::new\(|\b(ctl_pool|catalog_pool|pool_of|RegistryPools|CatalogEndpoint|BackendSession|Backends)\b'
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
  echo "MariaDB backend code is left (run with --list to see it)" >&2
  exit 1
fi
exit 0
