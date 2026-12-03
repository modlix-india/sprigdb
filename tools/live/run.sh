#!/usr/bin/env bash
# Runs a live test suite: starts what it needs (a reference server in a
# container, the engine-only stack of stack.sh), exports the SPRIG_TEST_*
# variables its tests read, and runs its #[ignore]d tests with --ignored.
# A test whose variables are missing fails; nothing passes by skipping.
#
#   tools/live/run.sh list                 the suites and what each needs
#   tools/live/run.sh <suite> [--keep]     run one; --keep leaves its containers and stack up
#
# Suites:
#   redis-engine  the engine's Redis commands, Lua and streams against a reference
#                 Redis 7.4.11 (sprig-redis-engine: diff_engine, diff_lua,
#                 diff_streams); the engine runs in the test process. Needs Docker.
#   redis         the gateway's Redis listener against a reference Redis 7.4.11
#                 (sprig-redis: diff_live, all but the sharded case). Needs Docker
#                 and the stack's binaries.
#   mongo         the gateway's MongoDB listener against a reference MongoDB 7.0.48
#                 (sprig-proto-mongo: driver_live, expr_live, stage_diff_live).
#                 Needs Docker and the stack's binaries.
#   elle          Elle list-append on engine databases (sprig-testkit: elle_engine) on a
#                 three-gateway stack with placement on: gateway 1's MariaDB port at
#                 SERIALIZABLE and REPEATABLE READ (snapshot isolation), then its MySQL
#                 port at SERIALIZABLE. Needs Docker (builds sprigdb-elle:dev if missing)
#                 and the stack's binaries (a release build in SPRIG_LIVE_BIN is faster).
#   isolation     tenant isolation through the gateways (sprig-testkit: m03_leaks,
#                 m03_settings, m05_isolation) on a three-gateway stack: no physical
#                 name in any byte a tenant receives, an object-scope setting read on
#                 every gateway within seconds and bounded, grants and revokes on both
#                 personas reaching the other gateways. Needs the stack's binaries.
#   kafka         the gateway's Kafka listener with sprig-proto-kafka's own client
#                 (sprig-proto-kafka: live, all 8 tests) on a stack of
#                 SPRIG_LIVE_GATEWAYS gateways (default 1; 3 needs
#                 SPRIGDB_ENGINE_INSECURE_CLUSTER=true without Raft TLS): turns on TLS
#                 (optional) on the Kafka port and makes what the tests read, in tenant
#                 live: database kr, a dual-password user (kdual), a user without SCRAM
#                 verifiers (klegacy, through the accounts export and import), a group
#                 with offsets committed from SQL (checked against what Kafka prints),
#                 and a FOR EACH TENANT stream with records in member livefk (its fan-in
#                 topic) plus a stream of livefk's own that must stay hidden. The
#                 SPRIG_KAFKA_* names (DB, GROUP, ADDR: the bootstrap broker, default
#                 gateway 1) may be set to override. Needs Docker, curl, jq, openssl and
#                 the stack's binaries.
#
# Variables: SPRIG_LIVE_REF_PORT (reference servers' host port base, default
# 45500), CARGO_TEST_ARGS (extra cargo test arguments, e.g. --release), and
# stack.sh's SPRIG_LIVE_* variables. LIVE_PREFIX names this run's containers
# (<prefix>-redis-ref, <prefix>-mongo-ref, and stack.sh's <prefix>-etcd), so two
# agents' runs on one machine don't remove each other's; it defaults to
# <agent>-live when SPRIG_LIVE_NAME is the build VM's <agent>-live-etcd, else
# sprig-live-$USER. Containers are removed at the end unless --keep. Two runs
# at once also need their own SPRIG_LIVE_PORT and SPRIG_LIVE_REF_PORT.
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
HERE=$ROOT/tools/live
STACK=$HERE/stack.sh
REF=${SPRIG_LIVE_REF_PORT:-45500}
if [[ -z ${LIVE_PREFIX:-} ]]; then
    case ${SPRIG_LIVE_NAME:-} in
    *-live-etcd) LIVE_PREFIX=${SPRIG_LIVE_NAME%-etcd} ;;
    *) LIVE_PREFIX=sprig-live-${USER:-$(id -un)} ;;
    esac
fi
export LIVE_PREFIX
REDIS_REF=$LIVE_PREFIX-redis-ref
MONGO_REF=$LIVE_PREFIX-mongo-ref
KEEP=0
read -r -a CARGO_X <<<"${CARGO_TEST_ARGS:-}"
say() { echo "live: $*"; }
die() {
    echo "live: $*" >&2
    exit 1
}
need_cmd() { command -v "$1" >/dev/null || die "needs $1 on the path"; }

ref_redis() { # a reference Redis on 127.0.0.1:$REF
    docker rm -f "$REDIS_REF" >/dev/null 2>&1 || true
    docker run -d --name "$REDIS_REF" --memory 512m -p "127.0.0.1:$REF:6379" redis:7.4.11 \
        redis-server --save "" --appendonly no >/dev/null
    for _ in $(seq 1 60); do
        docker exec "$REDIS_REF" redis-cli ping 2>/dev/null | grep -q PONG && return
        sleep 0.5
    done
    die "the reference Redis didn't start"
}
ref_mongo() { # a reference MongoDB on 127.0.0.1:$REF+1, a one-node replica set
    # 7.0.48, not 8.0.34: mongod 8.0.34 exits at start on Linux 6.19 and newer kernels
    # (7.0 included) with "a known incompatibility" (SERVER-121912). The recorded corpora
    # in the tests stay MongoDB 8.0.34's answers. A replica set because change streams
    # need one (the tests dial it with directConnection=true; SE1188).
    docker rm -f "$MONGO_REF" >/dev/null 2>&1 || true
    docker run -d --name "$MONGO_REF" --memory 768m -p "127.0.0.1:$((REF + 1)):27017" mongo:7.0.48 \
        --replSet rs0 --bind_ip_all --wiredTigerCacheSizeGB 0.25 >/dev/null
    for _ in $(seq 1 120); do
        docker exec "$MONGO_REF" mongosh --quiet --eval 'db.runCommand({ping: 1}).ok' 2>/dev/null | grep -q 1 && break
        sleep 0.5
    done
    docker exec "$MONGO_REF" mongosh --quiet --eval \
        'rs.initiate({_id: "rs0", members: [{_id: 0, host: "127.0.0.1:27017"}]})' >/dev/null 2>&1 || true
    for _ in $(seq 1 120); do
        docker exec "$MONGO_REF" mongosh --quiet --eval 'db.hello().isWritablePrimary' 2>/dev/null | grep -q true && return
        sleep 0.5
    done
    die "the reference MongoDB didn't start"
}
elle_image() { # elle-cli's image, built once
    docker image inspect sprigdb-elle:dev >/dev/null 2>&1 ||
        docker build -q -t sprigdb-elle:dev "$ROOT/deploy/compose/elle" >/dev/null
}
stack_up() { # the stack with one gateway (or $1) and tenant "live"
    "$STACK" up "${1:-1}"
    "$STACK" tenant live sprig-live-app
}

# ---- kafka: what sprig-proto-kafka's tests/live.rs reads ----
http_sql() { # http_sql <login> <password> <statement>: through gateway 1's HTTP listener,
    # retried while the answer is retryable (a new unit or instance starting: 39110, 39899)
    local body code out
    body=$(jq -cn --arg s "$3" '{sql: $s}')
    out=$(mktemp)
    for _ in $(seq 1 120); do
        code=$(curl -sS -o "$out" -w '%{http_code}' -u "$1:$2" -H 'content-type: application/json' \
            -d "$body" "http://127.0.0.1:$("$STACK" port 1 http)/v1/databases/-/sql:execute") || code=000
        if [[ $code == 200 ]]; then
            rm -f "$out"
            return 0
        fi
        [[ $code == 000 ]] || jq -e '.retryable == true' "$out" >/dev/null 2>&1 || break
        sleep 0.5
    done
    say "SQL as $1 failed (HTTP $code): $3"
    cat "$out" >&2
    echo >&2
    rm -f "$out"
    return 1
}
kafka_fixtures() { # the users, grants, streams and records of tests/live.rs, in tenant live
    local t=live pw=sprig-live-app member=livefk admin i acc
    # Stream names of this run, so a stack that ran the suite before serves again.
    local offs=koffs_$$ fan=kfan_$$ own=kown_$$
    local db=${SPRIG_KAFKA_DB:-kr} group=${SPRIG_KAFKA_GROUP:-live_offsets}
    admin=$("$STACK" env | sed -n 's/^SPRIG_LIVE_ADMIN=//p')
    # TLS on the Kafka port (the tests log in with PLAIN over TLS, SCRAM in plaintext).
    "$STACK" ctl settings set listener.kafka.tls optional --scope dc:dc-a --reason "tools/live kafka" --yes >/dev/null
    for i in $(seq 1 "$("$STACK" status | grep -c '^gw[0-9] up')"); do
        for _ in $(seq 1 60); do
            openssl s_client -connect "127.0.0.1:$("$STACK" port "$i" kafka)" -servername localhost \
                </dev/null 2>/dev/null | grep -q 'BEGIN CERTIFICATE' && continue 2
            sleep 0.5
        done
        die "gateway $i's Kafka port didn't take TLS"
    done
    http_sql "$t.app" "$pw" "CREATE DATABASE IF NOT EXISTS $db"
    # Dual passwords: kdual's old one retained (RETAIN CURRENT PASSWORD).
    "$STACK" ctl tenant user add "$t" kdual --password kdual-old-1 --if-not-exists --yes >/dev/null
    http_sql "$t.app" "$pw" "ALTER USER kdual IDENTIFIED BY 'kdual-old-1'"
    http_sql "$t.app" "$pw" "ALTER USER kdual IDENTIFIED BY 'kdual-new-1' RETAIN CURRENT PASSWORD"
    # No SCRAM verifiers: an account export carries none, so klegacy is exported,
    # dropped and imported again; its first PLAIN login adds them (the test checks that).
    "$STACK" ctl tenant user add "$t" klegacy --password klegacy-pw-1 --if-not-exists --yes >/dev/null
    acc=$(mktemp)
    curl -fsS "$admin/admin/v1/tenants/$t/accounts" |
        jq '{users: [.users[] | select(.name == "klegacy")], roles: []}' >"$acc"
    jq -e '.users | length == 1' "$acc" >/dev/null || die "klegacy isn't in the accounts export"
    http_sql "$t.app" "$pw" "DROP USER klegacy"
    curl -fsS -X POST -H 'content-type: application/json' --data-binary "@$acc" \
        "$admin/admin/v1/tenants/$t/accounts" >/dev/null || die "the accounts import of klegacy failed"
    rm -f "$acc"
    # A group with offsets committed from SQL; Kafka must print the same.
    http_sql "$t.app" "$pw" "CREATE STREAM $db.$offs PARTITIONS 2"
    http_sql "$t.app" "$pw" "INSERT INTO $db.$offs (key, value) VALUES ('a', '1'), ('b', '2'), ('c', '3'), ('d', '4')"
    for i in 0 1; do http_sql "$t.app" "$pw" "CALL sprig.commit_offset('$group', '$db.$offs', $i, $((i + 1)))"; done
    KAFKA_OFFSETS="offset $db.$offs 0 1|offset $db.$offs 1 2"
    # Fan-in: a FOR EACH TENANT stream with 5 records in member livefk's instance,
    # and a stream of livefk's own, which tenant live must not see.
    "$STACK" ctl tenant create "$member" --under "$t" --yes >/dev/null 2>&1 || true
    http_sql "$t.app" "$pw" "CREATE STREAM $db.$fan FOR EACH TENANT PARTITIONS 2"
    http_sql "$t.app" "$pw" "GRANT SPRIG_FAN_IN ON *.* TO app"
    for i in 1 2 3 4 5; do
        http_sql "$t.app" "$pw" "INSERT INTO $db.$fan FOR TENANT $member (key, value) VALUES ('k$i', 'v$i')"
    done
    for _ in $(seq 1 20); do
        "$STACK" ctl tenant user add "$member" app --password "$pw" --if-not-exists --yes >/dev/null 2>&1 && break
        sleep 2
    done
    http_sql "$member.app" "$pw" "CREATE DATABASE IF NOT EXISTS krown"
    http_sql "$member.app" "$pw" "CREATE STREAM krown.$own PARTITIONS 1"
    http_sql "$member.app" "$pw" "INSERT INTO krown.$own (key, value) VALUES ('k', 'own')"
    export SPRIG_KAFKA_ADDR=${SPRIG_KAFKA_ADDR:-127.0.0.1:$("$STACK" port 1 kafka)}
    export SPRIG_KAFKA_CA=$ROOT/deploy/compose/gateway-certs/ca.pem
    export SPRIG_KAFKA_USER=$t.app SPRIG_KAFKA_PASSWORD=$pw SPRIG_KAFKA_DB=$db SPRIG_KAFKA_SCRAM=1
    export SPRIG_KAFKA_DUAL_USER=$t.kdual SPRIG_KAFKA_DUAL_PASSWORDS=kdual-new-1,kdual-old-1
    export SPRIG_KAFKA_LEGACY_USER=$t.klegacy SPRIG_KAFKA_LEGACY_PASSWORD=klegacy-pw-1
    export SPRIG_KAFKA_GROUP=$group
    export SPRIG_KAFKA_FANIN_TOPIC=__t.$member.$db.$fan SPRIG_KAFKA_FANIN_COUNT=5
    export SPRIG_KAFKA_FANIN_HIDDEN=__t.$member.krown.$own
}
cleanup() {
    [[ $KEEP == 1 ]] && return
    docker rm -f "$REDIS_REF" "$MONGO_REF" >/dev/null 2>&1 || true
    [[ ${STACK_STARTED:-0} == 1 ]] && "$STACK" down || true
}

tests() { # tests <crate> <test binary>... [-- <test harness args>]: their #[ignore]d tests, one at a time
    local crate=$1 args=()
    shift
    while [[ $# -gt 0 && $1 != -- ]]; do
        args+=(--test "$1")
        shift
    done
    [[ ${1:-} == -- ]] && shift
    (cd "$ROOT" && cargo test --locked "${CARGO_X[@]+"${CARGO_X[@]}"}" -p "$crate" "${args[@]}" -- --ignored --test-threads 1 "$@")
}

suite() {
    case $1 in
    redis-engine)
        ref_redis
        export SPRIG_TEST_REDIS_REF=127.0.0.1:$REF
        tests sprig-redis-engine diff_engine diff_lua diff_streams
        ;;
    redis)
        ref_redis
        STACK_STARTED=1
        stack_up
        export SPRIG_TEST_REDIS_REF=127.0.0.1:$REF
        p=$("$STACK" port 1 redis)
        export SPRIG_TEST_REDIS_SPRIG=redis://live.app:sprig-live-app@127.0.0.1:$p
        # The sharded case needs a second cluster and a pin: not this stack.
        tests sprig-redis diff_live -- --skip sharded_by_a_pin
        ;;
    mongo)
        ref_mongo
        STACK_STARTED=1
        stack_up
        export SPRIG_TEST_MONGO_REF_URI="mongodb://127.0.0.1:$((REF + 1))/?directConnection=true"
        p=$("$STACK" port 1 mongo)
        export SPRIG_TEST_MONGO_URI="mongodb://live.app:sprig-live-app@127.0.0.1:$p/?authSource=admin&directConnection=true"
        tests sprig-proto-mongo driver_live expr_live stage_diff_live
        ;;
    elle)
        elle_image
        STACK_STARTED=1
        SPRIG_LIVE_PLACEMENT=on "$STACK" up 3
        "$STACK" tenant elle elle-pw-1
        export SPRIG_TEST_ELLE=1
        local port
        for port in mariadb mysql; do
            say "elle on gateway 1's $port port"
            # MySQL's REPEATABLE READ is not snapshot isolation: checked on MariaDB's port only.
            SPRIG_TEST_ELLE_RR_SI=$([[ $port == mariadb ]] && echo 1 || echo 0) \
                SPRIG_TEST_ELLE_URL="mysql://elle.app:elle-pw-1@127.0.0.1:$("$STACK" port 1 "$port")" \
                tests sprig-testkit elle_engine -- --nocapture
        done
        ;;
    isolation)
        STACK_STARTED=1
        # Three nodes replicate over plain TCP: a test stack only.
        export SPRIGDB_ENGINE_INSECURE_CLUSTER=true
        "$STACK" up 3
        "$STACK" tenant isoa sprig-iso-a
        "$STACK" tenant isob sprig-iso-b
        local my1 ma1 ma2 ma3
        my1=$("$STACK" port 1 mysql)
        ma1=$("$STACK" port 1 mariadb)
        ma2=$("$STACK" port 2 mariadb)
        ma3=$("$STACK" port 3 mariadb)
        export SPRIG_TEST_M03_A=mysql://isoa.app:sprig-iso-a@127.0.0.1:$ma1
        export SPRIG_TEST_M03_B=mysql://isob.app:sprig-iso-b@127.0.0.1:$ma1
        export SPRIG_TEST_M03_OBSERVERS=mysql://isoa.app:sprig-iso-a@127.0.0.1:$ma2,mysql://isoa.app:sprig-iso-a@127.0.0.1:$ma3
        # An engine key with every scope (reads.* goes with the MariaDB read routing).
        export SPRIG_TEST_M03_SETTING_KEY=amqp.max_message_bytes SPRIG_TEST_M03_SETTING_MAX=536870912
        export SPRIG_TEST_M05_A=mysql://isoa.app:sprig-iso-a@127.0.0.1:$ma1
        export SPRIG_TEST_M05_B=mysql://isob.app:sprig-iso-b@127.0.0.1:$ma1
        export SPRIG_TEST_M05_MYSQL_PORT=$my1
        export SPRIG_TEST_M05_SECOND=127.0.0.1:$ma2
        tests sprig-testkit m03_leaks m03_settings m05_isolation -- --nocapture
        ;;
    kafka)
        need_cmd openssl
        STACK_STARTED=1
        stack_up "${SPRIG_LIVE_GATEWAYS:-1}"
        kafka_fixtures
        local log line want
        log=$(mktemp)
        tests sprig-proto-kafka live -- --nocapture | tee "$log"
        # live_print_group_offsets printed the group's offsets: the SQL commits. (Its
        # first line follows "test live_print_group_offsets ... " on the same line.)
        IFS='|' read -r -a want <<<"$KAFKA_OFFSETS"
        for line in "${want[@]}"; do
            grep -qE "(^|\.\.\. )$line\$" "$log" || die "OffsetFetch didn't print \"$line\" (the SQL commit)"
        done
        rm -f "$log"
        ;;
    *) die "unknown suite $1 (run.sh list)" ;;
    esac
}

case ${1:-list} in
list) sed -n '/^# Suites:/,/^# Variables:/p' "$0" | sed 's/^# \{0,1\}//' | sed '$d' ;;
*)
    s=$1
    shift
    [[ ${1:-} == --keep ]] && KEEP=1
    trap cleanup EXIT
    suite "$s"
    say "suite $s passed"
    ;;
esac
