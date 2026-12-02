#!/usr/bin/env bash
# Stops what .github/actions/sprig-stack started (tools/live/stack.sh: its
# processes and its etcd container), and the reference servers of
# deploy/compose/ci/refs.sh. Never fails: it runs in `if: always()` steps.
#
#   stack-down.sh
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../../.." || exit 1
deploy/compose/ci/refs.sh down mysql mariadb || true
tools/live/stack.sh down || true
