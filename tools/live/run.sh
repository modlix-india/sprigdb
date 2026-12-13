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
#   elle-sharded  the same Elle runs over a table split four ways (elle_engine's
#                 elle_list_append_over_spread_shards, N2 M12's gate, SE1614): three
#                 gateways with placement on, shard leaders spread, replication.global_snapshot
#                 on, clocks at -ELLE_SKEW_MS, 0 and +ELLE_SKEW_MS (default 200; the test clock
#                 offset, a test cluster only) and replication.max_offset_ms ELLE_MAX_OFFSET_MS
#                 (default 600, so the widest pair stays under 80%). Clients enter through a
#                 gateway that doesn't lead the tenant. ELLE_PAUSES=1 also pauses (SIGSTOP)
#                 a gateway that leads a unit, never the entry one, for 3-8 s every few seconds.
#                 Needs Docker, curl, jq and the stack's binaries.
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
#   gateway       sprig-gateway's live tests of engine behaviour that ran on the MariaDB
#                 Compose stack before (SE1501): logins and TLS, change feeds, logic,
#                 triggers, inheritance, SQL over HTTP, search through SQL, traces (the
#                 GATEWAY_TESTS list below) on one gateway with a worker, tenants acme
#                 and globex (login app, password sprig-dev-app) and the child tenants the
#                 inheritance tests read. Needs curl, jq and the stack's binaries.
#   rls           the row-level security tests (RLS_TESTS below: SQL, definer routines,
#                 Redis keys, search) on the gateway suite's stack and fixtures.
#   gateway3      the same for the tests that need two gateways (a Studio cursor
#                 forwarded over the peer service; a drained gateway) on three gateways.
#   soak          soak_live: listeners rebind under load while certificates rotate (copies
#                 of the dev certificate and a second one from the dev CA), TLS modes and
#                 live settings flip; SPRIG_SOAK_SECONDS long (default 600). Needs openssl.
#   logins-notls  MySQL and MariaDB logins without TLS (logins_notls.sh) with MySQL 8.4's
#                 and 8.0's mysql, MariaDB 11.8's mariadb, sysbench, MySQL Connector/J and
#                 MariaDB Connector/J: caching_sha2_password's RSA exchange and fast cache,
#                 FLUSH PRIVILEGES, the published and kept RSA key, mysql_native_password,
#                 sha256_password, 1524 for other plugins; on SPRIG_LIVE_GATEWAYS gateways
#                 (default 1). Needs Docker, sysbench, curl and openssl; fetches the two
#                 driver jars from Maven Central once (NOTLS_JARS).
#   dc-smoke      three data centres on this machine (seam D5, SE2109): stack.sh up --dcs
#                 a:3,b:3,w:1 --wan a-b=30,a-w=60,b-w=80. Checks the three DCs and their
#                 controllers come up, every gateway's delay file, a tenant serving SQL through
#                 gateway 1 (DC a), the link delay measured on its commits (dc-a's gateways
#                 linked at a 100 ms round trip: each commit takes about one round trip more,
#                 and as before once unlinked), then a clean shutdown (no process or etcd
#                 container left). Needs Docker, curl, jq, mysql and the stack's binaries.
#   dc-fence      the DC fence at the unit (seam D4, SE2104): the dc-smoke stack with
#                 self-fencing on (SPRIG_LIVE_SELF_FENCE=1). sprig-gateway's dc_fence_live:
#                 writes on dc-a over SQL, Redis, MongoDB, Kafka and AMQP; dc-a's controller
#                 stopped (SIGSTOP), every protocol answers its 39501 form within the DC
#                 lease plus the fence lead; resumed, every protocol writes again within
#                 15 s. Needs Docker, curl, jq and the stack's binaries.
#
# Variables: SPRIG_LIVE_REF_PORT (reference servers' host port base, default
# 45500), CARGO_TEST_ARGS (extra cargo test arguments, e.g. --release),
# LIVE_TESTS (the gateway suite's test binaries instead of its list), and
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
B_PORT=${SPRIG_LIVE_PORT:-45000}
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
# ---- gateway, gateway3, soak: sprig-gateway's ported live tests (SE1501) ----
GW_PW=sprig-dev-app
# Binaries whose every ignored test passes on the engine stack.
GATEWAY_TESTS=(wireup_live mongo_point_live feed_cancel_live set_password_live syntax_error_live sql_errors_live trace_live
    search_sql_paths_live logic_follow_live logic_live inherit_change_streams_live inherit_dropdb_live
    inherit_newshare_live http_live m03_live
    logic_lua_live logic_js_features_live logic_trigger_rollback_live trigger_toggle_live
    rls_change_streams_live triggers_live inherit_live processlist_secrets_live language_live
    logic_validation_engine_live sql_prepare_scope_live logic_column_change_live
    logic_call_budget_live logic_js_bound_live logic_rollout_key_live logic_protocols_live rls_mongo_live
    sink_test_live)
# Also ported, out of the list while they are timing-sensitive on a loaded build VM: authjwt_live
# (a just-in-time account's first HTTP login can meet 1044 before its role reaches the gateway) and
# logic_db_call_live (a 1.1 MB JavaScript string can pass logic.function_budget_ms: 1317). Run them
# with LIVE_TESTS.
# The row-level security tests (the `rls` suite), on the gateway suite's stack (the search ones
# with Redis FT.* under row policies: SE1784).
RLS_TESTS=(rls_live rls_definer_live rls_kv_live rls_search_live rls_search_expand_live
    rls_search_paths_live)
gw_sql() { # gw_sql <statement>: as acme.app through gateway 1's HTTP listener
    http_sql acme.app "$GW_PW" "$1"
}
gw_redis_touch() { # AUTH and SET as acme.app through gateway 1's Redis port: its Redis database exists after
    local p
    p=$("$STACK" port 1 redis)
    exec 7<>"/dev/tcp/127.0.0.1/$p" || die "gateway 1's Redis port didn't answer"
    printf '*3\r\n$4\r\nAUTH\r\n$8\r\nacme.app\r\n$%d\r\n%s\r\n*3\r\n$3\r\nSET\r\n$7\r\nlive:k1\r\n$1\r\nv\r\n' \
        ${#GW_PW} "$GW_PW" >&7
    timeout 5 head -c 64 <&7 >/dev/null 2>&1 || true
    exec 7>&-
}
gw_fixtures() { # gw_fixtures <gateways>: tenants, settings and objects the ported tests read
    local t
    for t in acme globex m7a icsa rwsa bf10sys r9fetsys; do "$STACK" tenant "$t" "$GW_PW" >/dev/null; done
    "$STACK" tenant icsb "$GW_PW" icsa >/dev/null
    "$STACK" tenant bf11kid "$GW_PW" acme >/dev/null
    for t in bf10ca bf10cb; do "$STACK" tenant "$t" "$GW_PW" bf10sys >/dev/null; done
    for t in r9fetca r9fetcb r9fetcc; do "$STACK" tenant "$t" "$GW_PW" r9fetsys >/dev/null; done
    GW_DIR=$(mktemp -d)
    printf '#!/usr/bin/env bash\nexec %q setdc "$@"\n' "$STACK" >"$GW_DIR/setdc.sh"
    printf '#!/usr/bin/env bash\nexec %q ctl "$@"\n' "$STACK" >"$GW_DIR/ctl.sh"
    printf '#!/usr/bin/env bash\nexec %q tenant "$1" %q r9fetsys\n' "$STACK" "$GW_PW" >"$GW_DIR/child.sh"
    # inherit_newshare_live's crash tests: gateway 1 killed (-9) and started again.
    printf '#!/usr/bin/env bash\n%q kill gw1 && exec %q start gw1\n' "$STACK" "$STACK" >"$GW_DIR/restart.sh"
    chmod +x "$GW_DIR"/*.sh
    "$STACK" setdc api.stream.heartbeat_seconds 1
    # A text setting: its record holds a JSON string (a bare JSON array
    # isn't a setting value, and the gateways skipped the record: 39213).
    "$STACK" setdc sink.internal_destinations '"[\"127.0.0.0/8\"]"'
    # sink_test_live's webhook receiver and its closed port, and the
    # connection processlist_secrets_live creates, on acme's allowlist.
    "$STACK" ctl settings set sink.destination_allowlist \
        "[\"127.0.0.1:$((B_PORT + 176))\", \"127.0.0.1:$((B_PORT + 177))\", \"127.0.0.1:9\"]" \
        --scope tenant:acme --reason "tools/live gateway" --yes >/dev/null
    gw_sql "GRANT SPRIG_SINK_ADMIN ON *.* TO app"
    gw_sql "CREATE DATABASE IF NOT EXISTS gwbig"
    # Redis databases read from SQL (and take row policies) as tables of the
    # SQL database `redis.logical_database` names, once the tenant has one
    # (engine/redistable.rs): the rls_kv and rls_search tests' redis.db0.
    gw_sql "CREATE DATABASE IF NOT EXISTS redis"
    gw_redis_touch
    [[ $1 == 1 ]] || return 0
    # HTTPS on gateway 1 (the stack leaves it off), for the REST and gRPC tests over TLS.
    "$STACK" setdc listener.https.bind "\"127.0.0.1:$((B_PORT + 108))\""
    "$STACK" setdc listener.https.enabled true
    sleep 3
}
gw_env() { # the variables of the ported tests, on gateway 1 (gateway 2 where two are needed)
    local h=127.0.0.1 st=${SPRIG_LIVE_STATE:-$ROOT/target/live-stack}
    local sql=$h:$("$STACK" port 1 mysql) mdb=$h:$("$STACK" port 1 mariadb) http=$h:$("$STACK" port 1 http)
    local mongo=$h:$("$STACK" port 1 mongo) redis=$h:$("$STACK" port 1 redis) amqp=$h:$("$STACK" port 1 amqp)
    local murl="mongodb://acme.app:$GW_PW@$mongo/?authSource=admin&directConnection=true"
    local tele=http://$h:$("$STACK" port 1 readyz) acme_id
    acme_id=$(awk '$1 == "acme" {print $2}' "$st/tenants" | tail -1)
    export SPRIG_TEST_WIREUP_PORT=${sql#*:} SPRIG_TEST_WIREUP_SET=$GW_DIR/setdc.sh SPRIG_TEST_WIREUP_PASSWORD=$GW_PW
    export SPRIG_TEST_POINT_SQL=$sql SPRIG_TEST_POINT_MONGO=$mongo SPRIG_TEST_POINT_TENANT=acme
    export SPRIG_TEST_FC_SQL=mysql://acme.app:$GW_PW@$sql SPRIG_TEST_FC_HTTP=$http SPRIG_TEST_FC_LOGIN=acme.app:$GW_PW SPRIG_TEST_FC_MONGO=$murl
    export SPRIG_TEST_SET_PASSWORD=${sql#*:},${mdb#*:} SPRIG_TEST_SET_PASSWORD_LOGIN=acme.app:$GW_PW
    export SPRIG_TEST_FX_URL=mysql://acme.app:$GW_PW@$sql
    export SPRIG_TEST_SYNTAX=$sql,$http,acme.app,$GW_PW
    export SPRIG_TEST_SQLERR=$sql,$mdb,acme.app,$GW_PW
    export SPRIG_TEST_OPS_TRACE=$sql,$tele,acme.app,$GW_PW
    export SPRIG_TEST_SQLS_SQL=$sql SPRIG_TEST_SQLS_TENANT=acme SPRIG_TEST_SQLS_SETTING=$GW_DIR/setdc.sh SPRIG_TEST_SQLS_BACKEND=engine
    export SPRIG_TEST_LOGIC_GATEWAY=$sql,$http SPRIG_TEST_LOGIC_USER=acme.app SPRIG_TEST_LOGIC_PASSWORD=$GW_PW
    export SPRIG_TEST_LOGIC_AMQP=$amqp SPRIG_TEST_LOGIC_TENANT=$acme_id
    export SPRIG_TEST_SPS_GATEWAY=$mdb
    # authjwt_live, language_live, logic_validation_engine_live.
    export AJ_MYSQL=${sql#*:} AJ_MARIADB=${mdb#*:} AJ_HTTP=${http#*:} AJ_REDIS=${redis#*:} AJ_MONGO=${mongo#*:}
    # (No AJ_LOG: the stack's gateways keep audit events out of gw1.log; the test's
    # optional audit-line checks need a log that has them.)
    export AJ_ADMIN=$((B_PORT + 80))
    export SPRIG_TEST_LANG_GATEWAY=$sql,$http,$mongo SPRIG_TEST_HTTP_USER=acme.app SPRIG_TEST_HTTP_PASSWORD=$GW_PW
    export SPRIG_TEST_VALID_GATEWAY=$sql SPRIG_TEST_VALID_USER=acme.app SPRIG_TEST_VALID_PASSWORD=$GW_PW
    export SPRIG_TEST_VALID_HTTP=$http SPRIG_TEST_VALID_MONGO=$murl SPRIG_TEST_VALID_REDIS=redis://acme.app:$GW_PW@$redis
    export SPRIG_TEST_LOGIC_SQL=mysql://acme.app:$GW_PW@$sql SPRIG_TEST_LOGIC_MONGO=$murl
    export SPRIG_TEST_LOGIC_REDIS=redis://acme.app:$GW_PW@$redis SPRIG_TEST_R7JS_AMQP=$amqp
    export SPRIG_TEST_LCC_GATEWAY=$sql SPRIG_TEST_LCC_USER=acme.app SPRIG_TEST_LCC_PASSWORD=$GW_PW
    export SPRIG_TEST_TRIGGERS_GATEWAY=$sql SPRIG_TEST_TRIGGERS_AMQP=$amqp SPRIG_TEST_TRIGGERS_TENANT=$acme_id
    export SPRIG_TEST_TRIGGERS_WORKER_PIDFILE=$st/worker.pid SPRIG_TEST_TRIGGERS_WORKER_START="$STACK start worker"
    export SPRIG_TEST_ICS_SQL=$sql SPRIG_TEST_ICS_HTTP=$http SPRIG_TEST_ICS_TENANTS=icsa,icsb
    export SPRIG_TEST_INHDROP_GATEWAY=$sql SPRIG_TEST_INHDROP_SYSTEM=bf10sys SPRIG_TEST_INHDROP_MEMBERS=bf10ca,bf10cb
    export SPRIG_TEST_NEWSHARE_GATEWAY=$sql SPRIG_TEST_NEWSHARE_PARENT=acme SPRIG_TEST_NEWSHARE_CHILD=bf11kid
    export SPRIG_TEST_NEWSHARE_RESTART=$GW_DIR/restart.sh SPRIG_TEST_NEWSHARE_CTL=$GW_DIR/ctl.sh
    export SPRIG_TEST_M03_GATEWAY=$sql,$mdb
    export SPRIG_TEST_M7_GATEWAY=$sql,$http,$h:$((B_PORT + 108)) SPRIG_TEST_M7_USER=acme.app SPRIG_TEST_M7_PASSWORD=$GW_PW
    export SPRIG_TEST_SINKTEST_GATEWAY=$sql SPRIG_TEST_SINKTEST_TENANT=acme SPRIG_TEST_SINKTEST_AMQP=$amqp SPRIG_TEST_SINKTEST_HTTP=$http
    export SPRIG_TEST_SINKTEST_HOOK_PORT=$((B_PORT + 176)) SPRIG_TEST_SINKTEST_CLOSED=$h:$((B_PORT + 177))
    export SPRIG_TEST_PROCESSLIST_SECRETS=$sql SPRIG_TEST_PROCESSLIST_USER=acme.app SPRIG_TEST_PROCESSLIST_PASSWORD=$GW_PW
    export SPRIG_TEST_LARGE_GATEWAY=mysql://acme.app:$GW_PW@$sql/gwbig
    export SPRIG_TEST_RLS_SQL=$sql SPRIG_TEST_RLS_HTTP=$http SPRIG_TEST_RLS_MONGO=$mongo SPRIG_TEST_RLS_REDIS=$redis
    export SPRIG_TEST_RLS_TENANT=acme SPRIG_TEST_RLS_TENANT_ID=$acme_id SPRIG_TEST_RLS_ADMIN_PW=$GW_PW
    export SPRIG_TEST_RLS_SETTING=$GW_DIR/setdc.sh SPRIG_TEST_RLS_CTL=$GW_DIR/ctl.sh SPRIG_TEST_RLS=$sql,$mdb
    SPRIG_TEST_RLS_SUBTREE_CHILD=$(awk '$1 == "bf11kid" {print $2}' "$st/tenants" | tail -1)
    export SPRIG_TEST_RLS_SUBTREE_CHILD
    export SPRIG_TEST_INHERIT_GATEWAY=$sql SPRIG_TEST_INHERIT_SYSTEM=r9fetsys SPRIG_TEST_INHERIT_MEMBERS=r9fetca,r9fetcb,r9fetcc
    export SPRIG_TEST_INHERIT_LATE=r9fetcd SPRIG_TEST_INHERIT_CREATE=$GW_DIR/child.sh SPRIG_TEST_INHERIT_AMQP=$amqp
    export SPRIG_TEST_INHERIT_WORKER_PIDFILE=$st/worker.pid SPRIG_TEST_INHERIT_WORKER_START="$STACK start worker"
}
soak_certs() { # soak_certs <dir>: the dev certificate (a) and a second one from the dev CA (b), a as current
    local c=$1 g=$ROOT/deploy/compose/gateway-certs
    mkdir -p "$c"
    cp "$g/server.pem" "$c/server-a.pem"
    cp "$g/server-key.pem" "$c/server-a-key.pem"
    (cd "$c" && openssl req -new -newkey rsa:2048 -nodes -keyout server-b-key.pem -out b.csr -subj /CN=localhost \
        >/dev/null 2>&1 && printf 'subjectAltName=DNS:localhost,IP:127.0.0.1,DNS:host.docker.internal\n' >b.ext &&
        openssl x509 -req -in b.csr -CA "$g/ca.pem" -CAkey "$g/ca-key.pem" -CAcreateserial -out server-b.pem \
            -days 30 -extfile b.ext >/dev/null 2>&1) || die "the soak's second certificate wasn't made"
    cp "$c/server-a.pem" "$c/server.pem"
    cp "$c/server-a-key.pem" "$c/server-key.pem"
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
                tests sprig-testkit elle_engine -- --nocapture --exact elle_list_append_on_a_sprigdb_stack
        done
        ;;
    elle-sharded)
        need_cmd curl
        need_cmd jq
        elle_image
        STACK_STARTED=1
        # Three nodes replicate over plain TCP and take the test clock offset: a test stack only.
        export SPRIGDB_ENGINE_INSECURE_CLUSTER=true SPRIG_LIVE_PLACEMENT=on
        export SPRIGDB_ENGINE_SHARD_LEADERS=spread SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on
        # A stack kept from an earlier run is fine: its engines start empty with the new etcd (SE1824).
        "$STACK" up 3
        "$STACK" setdc replication.max_offset_ms "${ELLE_MAX_OFFSET_MS:-600}"
        local skew=${ELLE_SKEW_MS:-200} n st http="" metrics="" tid lead entry port nem=""
        st=${SPRIG_LIVE_STATE:-$ROOT/target/live-stack}
        # Gateways 1 and 3 again, their clocks moved (gateway 2 keeps the machine's).
        for n in 1 3; do
            "$STACK" stop "gw$n"
            SPRIGDB_TEST_CLOCK_OFFSET_MS=$([[ $n == 1 ]] && echo "-$skew" || echo "$skew") "$STACK" start "gw$n"
        done
        "$STACK" tenant elle elle-pw-1
        tid=$(awk '$1 == "elle" {print $2}' "$st/tenants" | tail -1)
        for n in 1 2 3; do
            http="$http,127.0.0.1:$("$STACK" port $n http)"
            metrics="$metrics,127.0.0.1:$("$STACK" port $n readyz)"
        done
        export SPRIG_TEST_ELLE=1 SPRIG_TEST_ELLE_HTTP=${http#,} SPRIG_TEST_ELLE_METRICS=${metrics#,}
        export SPRIG_TEST_ELLE_TENANT_ID=$tid SPRIG_TEST_ELLE_EXPECT_REMOTE=${SPRIG_TEST_ELLE_EXPECT_REMOTE:-1}
        # The gateway leading the tenant's unit; clients enter through another one.
        lead=""
        for _ in $(seq 1 60); do
            for n in 1 2 3; do
                curl -fsS --max-time 2 "http://127.0.0.1:$("$STACK" port $n http)/admin/v1/engine/units" 2>/dev/null |
                    jq -e --argjson u "$tid" '[.units[]? | select(.unit == $u and .leading)] | length > 0' \
                        >/dev/null 2>&1 && lead=$n
            done
            [[ -n $lead ]] && break
            sleep 1
        done
        entry=3
        [[ $lead == 3 ]] && entry=2
        say "tenant elle ($tid) led by gateway ${lead:-?}; clients enter through gateway $entry; clocks -$skew/0/+$skew ms"
        if [[ ${ELLE_PAUSES:-0} == 1 ]]; then
            (
                trap 'for n in 1 2 3; do "$STACK" cont "gw$n" >/dev/null 2>&1; done' EXIT
                k=0
                while sleep 3; do
                    # A gateway leading any unit, never the entry one.
                    v=""
                    for n in $(shuf -e 1 2 3); do
                        [[ $n == "$entry" ]] && continue
                        curl -fsS --max-time 2 "http://127.0.0.1:$("$STACK" port $n http)/admin/v1/engine/units" 2>/dev/null |
                            grep -q '"leading":true' && { v=$n; break; }
                    done
                    [[ -z $v ]] && continue
                    k=$((k + 1)) s=$((3 + RANDOM % 6))
                    say "pause $k: gateway $v for $s s"
                    "$STACK" pause "gw$v"
                    sleep "$s"
                    "$STACK" cont "gw$v"
                    sleep $((RANDOM % 4))
                done
            ) &
            nem=$!
        fi
        local rc=0
        for port in mariadb mysql; do
            say "elle over spread shards on gateway $entry's $port port"
            SPRIG_TEST_ELLE_RR_SI=$([[ $port == mariadb ]] && echo 1 || echo 0) \
                SPRIG_TEST_ELLE_URL="mysql://elle.app:elle-pw-1@127.0.0.1:$("$STACK" port $entry "$port")" \
                tests sprig-testkit elle_engine -- --nocapture --exact elle_list_append_over_spread_shards || rc=1
        done
        if [[ -n $nem ]]; then
            kill "$nem" 2>/dev/null
            # The killed loop's 143 isn't the suite's result (set -e would end it here).
            wait "$nem" 2>/dev/null || true
            for n in 1 2 3; do "$STACK" cont "gw$n" >/dev/null 2>&1; done
        fi
        ((rc == 0)) || die "elle-sharded failed"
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
    gateway)
        STACK_STARTED=1
        SPRIG_LIVE_WORKER=1 "$STACK" up 1
        gw_fixtures 1
        gw_env
        local only=("${GATEWAY_TESTS[@]}")
        [[ -z ${LIVE_TESTS:-} ]] || read -r -a only <<<"$LIVE_TESTS"
        tests sprig-gateway "${only[@]}"
        ;;
    rls)
        STACK_STARTED=1
        SPRIG_LIVE_WORKER=1 "$STACK" up 1
        gw_fixtures 1
        gw_env
        tests sprig-gateway "${RLS_TESTS[@]}"
        ;;
    gateway3)
        STACK_STARTED=1
        # Three nodes replicate over plain TCP: a test stack only.
        export SPRIGDB_ENGINE_INSECURE_CLUSTER=true
        SPRIG_LIVE_WORKER=1 "$STACK" up 3
        gw_fixtures 3
        gw_env
        local h=127.0.0.1
        export SPRIG_TEST_CF_SQL=$h:$("$STACK" port 1 mysql) SPRIG_TEST_CF_HTTP_A=$h:$("$STACK" port 1 http)
        export SPRIG_TEST_CF_HTTP_B=$h:$("$STACK" port 2 http) SPRIG_TEST_CF_TELEMETRY_B=$h:$("$STACK" port 2 readyz)
        export SPRIG_TEST_CF_ADMIN=127.0.0.1:$((B_PORT + 80)) SPRIG_TEST_CF_TENANT=acme
        export SPRIG_TEST_CF_USER=app SPRIG_TEST_CF_PASSWORD=$GW_PW
        export SPRIG_TEST_M7_DRAIN=$h:$("$STACK" port 1 mysql),$h:$("$STACK" port 1 http),$h:$("$STACK" port 1 readyz),$h:$("$STACK" port 2 mysql),$h:$("$STACK" port 2 http),$h:$("$STACK" port 2 readyz)
        tests sprig-gateway studio_cursor_forward_live
        # Last: the drained gateway 1 exits.
        tests sprig-gateway drain_live
        ;;
    soak)
        need_cmd openssl
        STACK_STARTED=1
        "$STACK" up 1
        "$STACK" tenant m7a "$GW_PW" >/dev/null
        local c h=127.0.0.1
        c=$(mktemp -d)
        soak_certs "$c"
        "$STACK" setdc tls.bundles.default.cert_path "\"$c/server.pem\""
        "$STACK" setdc tls.bundles.default.key_path "\"$c/server-key.pem\""
        "$STACK" setdc listener.https.bind "\"127.0.0.1:$((B_PORT + 108))\""
        "$STACK" setdc listener.https.enabled true
        sleep 3
        local st
        st=${SPRIG_LIVE_STATE:-$ROOT/target/live-stack}
        export SPRIG_TEST_M7_SOAK=$h:$("$STACK" port 1 mysql),$h:$("$STACK" port 1 http),$h:$((B_PORT + 108))
        export SPRIG_SOAK_CERTS=$c SPRIG_SOAK_PID=$(cat "$st/gw1.pid") SPRIG_SOAK_SECONDS=${SPRIG_SOAK_SECONDS:-600}
        tests sprig-gateway soak_live -- --nocapture
        ;;
    logins-notls)
        local c n=${SPRIG_LIVE_GATEWAYS:-1}
        for c in docker sysbench curl openssl mysql; do need_cmd "$c"; done
        STACK_STARTED=1
        # Three nodes replicate over plain TCP: a test stack only.
        [[ $n == 1 ]] || export SPRIGDB_ENGINE_INSECURE_CLUSTER=true
        "$STACK" up "$n"
        "$STACK" tenant notls sprig-notls-app
        NOTLS_GATEWAYS=$n "$HERE/logins_notls.sh" notls sprig-notls-app
        ;;
    dc-smoke)
        local c
        for c in docker curl jq mysql; do need_cmd "$c"; done
        STACK_STARTED=1
        "$STACK" up --dcs a:3,b:3,w:1 --wan a-b=30,a-w=60,b-w=80
        dc_smoke
        ;;
    dc-fence)
        local c
        for c in docker curl jq; do need_cmd "$c"; done
        STACK_STARTED=1
        SPRIG_LIVE_SELF_FENCE=1 "$STACK" up --dcs a:3,b:3,w:1 --wan a-b=30,a-w=60,b-w=80
        "$STACK" tenant dcfence dc-fence-pw >/dev/null
        local line
        while IFS= read -r line; do
            [[ $line == SPRIG_LIVE_SPRIGCTL=* ]] || export "${line?}"
        done < <("$STACK" env dcfence dc-fence-pw)
        tests sprig-gateway dc_fence_live -- --nocapture
        ;;
    *) die "unknown suite $1 (run.sh list)" ;;
    esac
}

# dc-smoke's checks on the stack up --dcs started (see Suites).
dc_smoke() {
    local st=${SPRIG_LIVE_STATE:-$ROOT/target/live-stack} up n
    up=$("$STACK" status | grep -c ' up ' || true)
    # Three controllers, seven gateways.
    [[ $up == 10 ]] || die "dc-smoke: $up processes up, not 10: $("$STACK" status | tr '\n' ';')"
    n=$("$STACK" ctl -o json dc list | jq '[.. | objects | select(has("dc_id")) | .dc_id] | unique | length')
    [[ $n == 3 ]] || die "dc-smoke: $n DCs listed, not 3"
    # gw1 (dc-a) waits 15 ms each way for dc-b's gw4 and 30 ms for dc-w's gw7 (by Raft id and peer
    # address); gw7 (dc-w) 40 ms for gw4.
    grep -qx '4 15' "$st/delay-1" && grep -qx '7 30' "$st/delay-1" &&
        grep -qx "127.0.0.1:$("$STACK" port 4 peer) 15" "$st/delay-1" && grep -qx '4 40' "$st/delay-7" ||
        die "dc-smoke: the delay files don't match the WAN: $(cat "$st/delay-1")"
    "$STACK" tenant dcsmoke dc-smoke-pw >/dev/null
    local p
    p=$("$STACK" port 1 mysql)
    sql() { mysql -h127.0.0.1 -P"$p" -udcsmoke.app -pdc-smoke-pw --batch --skip-column-names -e "$1" 2>"$st/dc-smoke.err"; }
    sql_failed() { die "dc-smoke: $1: $(grep -v 'password on the command line' "$st/dc-smoke.err" | tail -3)"; }
    for _ in $(seq 1 60); do sql "CREATE DATABASE IF NOT EXISTS d" && break; sleep 1; done
    sql "CREATE TABLE IF NOT EXISTS d.t (id INT PRIMARY KEY, v INT)" || sql_failed "CREATE TABLE failed"
    # Three sessions of 10 commits each; $ms is the fastest session's time per commit (the
    # added delay is a floor, noise only adds). Not a subshell: $next counts on.
    local next=0 ms=0
    per_commit() {
        local i r stmts t0 t1 best=999999
        for r in 1 2 3; do
            stmts=
            for i in $(seq 1 10); do next=$((next + 1)) stmts+="INSERT INTO d.t VALUES ($next, $i);"; done
            t0=$(now_ms)
            sql "$stmts" >/dev/null || sql_failed "inserts failed"
            t1=$(now_ms)
            (((t1 - t0) / 10 < best)) && best=$(((t1 - t0) / 10))
        done
        ms=$best
    }
    local base slow after
    per_commit
    per_commit
    base=$ms
    "$STACK" link gw1 gw2 100 >/dev/null
    "$STACK" link gw1 gw3 100 >/dev/null
    "$STACK" link gw2 gw3 100 >/dev/null
    sleep 1
    per_commit
    slow=$ms
    "$STACK" link gw1 gw2 off >/dev/null
    "$STACK" link gw1 gw3 off >/dev/null
    "$STACK" link gw2 gw3 off >/dev/null
    sleep 1
    per_commit
    after=$ms
    say "dc-smoke: ms per commit: $base, with dc-a's gateways 100 ms apart $slow, unlinked again $after"
    ((slow - base >= 80)) || die "dc-smoke: the link delay didn't show on commits ($base -> $slow ms)"
    ((after < base + 40)) || die "dc-smoke: commits stayed slow after the links were cleared ($after ms)"
    n=$(sql "SELECT COUNT(*) FROM d.t")
    [[ $n == "$next" ]] || die "dc-smoke: $n rows, not $next"
    "$STACK" down
    STACK_STARTED=0
    "$STACK" status | grep -q ' up ' && die "dc-smoke: processes left after down: $("$STACK" status | tr '\n' ';')"
    docker ps -a --format '{{.Names}}' | grep -q "^$LIVE_PREFIX-etcd" && die "dc-smoke: etcd containers left after down"
    say "dc-smoke: shut down clean"
}
now_ms() { if [[ -n ${EPOCHREALTIME:-} ]]; then local t=${EPOCHREALTIME/./}; echo $((t / 1000)); else python3 -c 'import time; print(int(time.time() * 1000))'; fi; }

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
