#!/usr/bin/env bash
# Turns on the gateway's protocol listeners for CI's heavy-suite jobs
# (.github/workflows/heavy-*.yml), on the stack .github/actions/sprig-stack
# started with tools/live/stack.sh: each listener's TLS mode and its tenant
# binding are written at dc scope in that stack's etcd, then it is enabled.
#
#   listeners.sh <listener>...      mongo, kafka, amqp, bolt, redis
#
# Ports: gateway 1's, as `tools/live/stack.sh port 1 <listener>` prints them.
# The action pins the ones the client harnesses use through
# SPRIG_LIVE_GW1_LISTEN (never the protocols' defaults, so a reference
# server of the same protocol can run on its usual port next to the gateway):
#
#   mongo 127.0.0.1:28017 (TLS optional)   kafka 127.0.0.1:29092 (TLS optional)
#   amqp  127.0.0.1:25672 (plaintext)      bolt  127.0.0.1:27687 (TLS optional)
#   redis 127.0.0.1:26379 (TLS optional)
#
# Kafka advertises 127.0.0.1 unless SPRIG_CI_KAFKA_HOST says otherwise (a
# client in a container on the host network reaches it there). AMQP and Redis
# bind plain user names to the tenant SPRIG_CI_TENANT (default acme), so
# `app` / sprig-dev-app logs in as acme.app.
#
# SPRIG_ETCD is the stack's etcd (the action sets it). Waits until each port
# accepts connections (60 s).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../../.."

etcd=${SPRIG_ETCD:?SPRIG_ETCD is the etcd of the stack, such as http://127.0.0.1:13279}
dc=${SPRIG_CI_DC:-dc-a}
tenant=${SPRIG_CI_TENANT:-acme}

b64() { printf '%s' "$1" | base64 | tr -d '\n'; }

# set <key> <json value>
set_setting() {
    local rec
    rec=$(jq -cn --argjson v "$2" '{v: 1, value: $v, set_by: "op:ci", reason: "deploy/compose/ci/listeners.sh"}')
    curl -fsS -X POST "$etcd/v3/kv/put" \
        -d "$(jq -cn --arg k "$(b64 "/sprig/dc/$dc/settings/$1")" --arg v "$(b64 "$rec")" '{key: $k, value: $v}')" >/dev/null
}

wait_port() {
    local port=$1
    timeout 60 bash -c "until (echo > /dev/tcp/127.0.0.1/$port) 2>/dev/null; do sleep 1; done" ||
        { echo "listeners: nothing listens on 127.0.0.1:$port after 60 s" >&2; exit 1; }
}

[[ $# -gt 0 ]] || { sed -n '2,/^set -euo/p' "$0" | sed -e '$d' -e 's/^# \{0,1\}//'; exit 2; }
for l in "$@"; do
    case $l in
    mongo | kafka | bolt | redis) tls=optional ;;
    amqp) tls=off ;;
    *) echo "listeners: unknown listener $l" >&2; exit 2 ;;
    esac
    port=$(tools/live/stack.sh port 1 "$l")
    set_setting "listener.$l.tls" "\"$tls\""
    case $l in
    kafka) set_setting kafka.advertised_host "\"${SPRIG_CI_KAFKA_HOST:-127.0.0.1}\"" ;;
    amqp | redis) set_setting "listener.$l.tenant" "\"$tenant\"" ;;
    esac
    sleep 1
    set_setting "listener.$l.enabled" true
    wait_port "$port"
    echo "listeners: $l on 127.0.0.1:$port (TLS $tls)"
done
