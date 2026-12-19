#!/usr/bin/env bash
# An engine-only SprigDB stack on this machine, for the live test suites,
# the checkers in tools/checkers and CI's heavy client suites: one etcd
# container, a controller, one to nine gateways (each with its own engine
# directory) and, with SPRIG_LIVE_WORKER=1, a worker. With three or more
# gateways every tenant's unit is replicated over Raft. No MariaDB.
#
# With --dcs, several data centres on this machine (seam D5, SE2109): an etcd
# per DC tier plus the global one, a controller per DC, each gateway in its DC
# (`[node] dc`, two-tier meta, SPRIGDB_ENGINE_MULTI_DC=true), and WAN delay
# from each gateway's link delay file (SPRIGDB_TEST_LINK_DELAY_FILE: Raft
# frames and peer calls wait a one-way delay per peer; test clusters only, so
# the gateways get SPRIGDB_ENGINE_INSECURE_CLUSTER=true).
#
#   tools/live/stack.sh up [N]                 start etcd, the controller and N gateways (default 1)
#   tools/live/stack.sh up --dcs a:3,b:3,w:1 [--wan a-b=30,a-w=60,b-w=80]
#                                              DCs dc-a, dc-b, dc-w (2 to 4 DCs, 9 gateways at
#                                              most, numbered in that order); --wan: round trips
#                                              in ms between DCs (half each way); the first DC's
#                                              controller bootstraps, the others are registered
#   tools/live/stack.sh wan <spec>|off         rewrite every gateway's delay file from round trips
#                                              between DCs (a-b=30,...), or clear them
#   tools/live/stack.sh link gwI gwJ <ms>|off  a round trip between two gateways (any stack started
#                                              with delay files), on top of the DCs' WAN
#   tools/live/stack.sh delays [gwN]           print the delay files
#   tools/live/stack.sh ctlat <dc> <args>      sprigctl against DC <dc>'s controller (a, b, ...);
#                                              e.g. `ctlat b node finalize <version>` (the build's,
#                                              Cargo.toml's workspace version) in each DC before a test that
#                                              needs the N3 record fields (cluster version, SE2100/SE2101)
#   tools/live/stack.sh tenant <name> [pw] [parent]  create tenant <name> (a child of parent, if
#                                              given) and its login <name>.app (password pw,
#                                              default sprig-live-app)
#   tools/live/stack.sh env [tenant] [pw]      print the stack's addresses as VAR=value lines
#   tools/live/stack.sh start|stop|kill gwN    one gateway (or worker, or a DC's controller-<dc>):
#                                              start, stop (SIGTERM), kill -9
#   tools/live/stack.sh pause|cont gwN       SIGSTOP / SIGCONT one gateway (a stopped, not dead, node)
#   tools/live/stack.sh status | down | purge  down stops the processes and removes etcd (the next
#                                              up starts the engines empty, logs kept); purge also
#                                              deletes the state directory
#   tools/live/stack.sh ctl <sprigctl args>    sprigctl against this stack's controller
#   tools/live/stack.sh setdc <key> <json>|-   a dc-scope setting written as the stack writes its own
#                                              (a JSON value; - deletes it)
#
# Variables:
#   SPRIG_LIVE_BIN    directory holding sprigdb and sprigctl (default target/debug;
#                     build them with `cargo build -p sprigdb -p sprigctl`)
#   SPRIG_LIVE_STATE  state directory: logs, engine directories, configs
#                     (default target/live-stack)
#   SPRIG_LIVE_PORT   port base B (default 45000). Ports, all on 127.0.0.1:
#                       etcd B+79 (the global tier in a DC stack); controller admin
#                       B+80, readyz B+81; gateway n (1..5): bolt B+100n, http +1,
#                       kafka +2, peer +3, mongo +4, amqp +5, mysql +6, mariadb +7,
#                       https +8 (run.sh, gateway 1), redis +9, native +10;
#                       Raft B+70+n; readyz B+90+n; worker readyz B+82;
#                       gateway n (6..9): the same offsets from B+520+20(n-6), Raft +11,
#                       readyz +12 (all below B+600);
#                       a DC stack's k-th DC (1..4): its tier's etcd B+50+k; its
#                       controller (k >= 2; the first DC's is the one above) admin
#                       B+60+k, readyz B+65+k
#   SPRIG_LIVE_LINK_DELAY  1: a plain stack's gateways get delay files too (stack.sh link)
#   SPRIG_LIVE_GW1_LISTEN  gateway 1's port for some listeners instead, as
#                     listener=port pairs separated by commas (mongo=28017,redis=26379):
#                     CI keeps its client harnesses' ports this way
#   SPRIG_LIVE_WORKER  1: up also starts a worker (sinks and scheduled jobs run on it)
#   SPRIG_LIVE_SELF_FENCE  1: up sets failover.self_fence true (default false; SE2104)
#   SPRIG_LIVE_NAME   name of the etcd container (default $LIVE_PREFIX-etcd)
#   LIVE_PREFIX       prefix of this stack's container names (default sprig-live-$USER),
#                     so two agents' stacks on one machine don't share or remove one etcd
#   SPRIG_LIVE_RAFT_SYNC_PIPELINE  passed to the gateways as SPRIGDB_ENGINE_RAFT_SYNC_PIPELINE
#   SPRIG_LIVE_RAFT_TLS  `issued`: Raft over mutual TLS with issued node certificates, as
#                     the chart's issued mode: each gateway makes its key in $S/raft-tls-<n>
#                     and the controller's internal CA (key in $S/ca.key, made here) signs it
#   SPRIG_LIVE_BLOB_POOL_FILES     passed as SPRIGDB_ENGINE_BLOB_POOL_FILES (default 2 here, 128 MiB
#                                  per gateway, not the product's 32: dev stacks are many and idle)
#   SPRIG_LIVE_PLACEMENT  passed as SPRIGDB_ENGINE_PLACEMENT: unset, the product's default
#                     (each tenant's unit only on the nodes its descriptor names); `off`:
#                     every node holds every unit
#   SPRIG_LIVE_BACKUP_DIR  one backup location (<dir>/store) and key file (<dir>/backup.key)
#                     for every gateway; default: each engine's own directory and key
#   SPRIG_LIVE_LOG    log filter for the controller and gateways (default info), e.g.
#                     info,sprig_raft::engine_node=debug
#
# Tenant ids come from B * 1,000,000 up (45,000,000,000 by default), below
# 2^38. Nothing here touches the default ports of other servers.
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
B=${SPRIG_LIVE_PORT:-45000}
S=${SPRIG_LIVE_STATE:-$ROOT/target/live-stack}
BIN=${SPRIG_LIVE_BIN:-$ROOT/target/debug}
NAME=${SPRIG_LIVE_NAME:-${LIVE_PREFIX:-sprig-live-${USER:-$(id -un)}}-etcd}
ETCD_PORT=$((B + 79))
ETCD=http://127.0.0.1:$ETCD_PORT
ADMIN=http://127.0.0.1:$((B + 80))
ID_BASE=$((B * 1000000))
mkdir -p "$S"

say() { echo "stack: $*"; }
die() {
    echo "stack: $*" >&2
    exit 1
}
need() { command -v "$1" >/dev/null || die "needs $1 on the path"; }
port() { # port <gateway n> <listener>
    local n=$1 off kv
    if [[ $n == 1 && -n ${SPRIG_LIVE_GW1_LISTEN:-} ]]; then
        for kv in ${SPRIG_LIVE_GW1_LISTEN//,/ }; do
            [[ ${kv%%=*} == "$2" ]] && { echo "${kv#*=}"; return; }
        done
    fi
    case $2 in
    bolt) off=0 ;; http) off=1 ;; kafka) off=2 ;; peer) off=3 ;; mongo) off=4 ;;
    amqp) off=5 ;; mysql) off=6 ;; mariadb) off=7 ;; https) off=8 ;; redis) off=9 ;;
    native) off=10 ;;
    raft) ((n <= 5)) && { echo $((B + 70 + n)); return; }; off=11 ;;
    readyz) ((n <= 5)) && { echo $((B + 90 + n)); return; }; off=12 ;;
    *) die "unknown listener $2" ;;
    esac
    if ((n <= 5)); then echo $((B + 100 * n + off)); else echo $((B + 520 + 20 * (n - 6) + off)); fi
}
ctl() { "$BIN/sprigctl" --endpoint "$ADMIN" "$@"; }
b64() { printf '%s' "$1" | base64 | tr -d '\n'; }
etcd_put() { # etcd_put <key> <value> [etcd url]
    curl -fsS -X POST "${3:-$ETCD}/v3/kv/put" \
        -d "$(jq -cn --arg k "$(b64 "$1")" --arg v "$(b64 "$2")" '{key: $k, value: $v}')" >/dev/null
}
record() { jq -cn --argjson v "$1" '{v: 1, value: $v, set_by: "op:live-stack", reason: "local live-test stack"}'; }
# A dc-scope setting: in a DC stack, in every DC's tier.
set_dc() {
    if ! dc_stack; then
        etcd_put "/sprig/dc/dc-a/settings/$1" "$(record "$2")"
        return
    fi
    local k
    for k in $(seq 1 "$(dc_count)"); do
        etcd_put "/sprig/dc/$(dc_id "$k")/settings/$1" "$(record "$2")" "$(dc_etcd "$k")"
    done
}
set_global() { etcd_put "/sprig/g/settings/$1" "$(record "$2")"; }
unset_dc() {
    local k ids=dc-a urls=$ETCD
    if dc_stack; then
        ids=$(for k in $(seq 1 "$(dc_count)"); do dc_id "$k"; done)
        urls=$(for k in $(seq 1 "$(dc_count)"); do dc_etcd "$k"; done)
    fi
    paste -d' ' <(echo "$ids") <(echo "$urls") | while read -r id url; do
        curl -fsS -X POST "$url/v3/kv/deleterange" \
            -d "$(jq -cn --arg k "$(b64 "/sprig/dc/$id/settings/$1")" '{key: $k}')" >/dev/null
    done
}

# --- DC stacks (--dcs) -------------------------------------------------------
# $S/dcs: one "name count" line per DC, in order; absent for a plain stack.
dc_stack() { [[ -s $S/dcs ]]; }
dc_count() { wc -l <"$S/dcs" | tr -d ' '; }
dc_name() { sed -n "${1}p" "$S/dcs" | cut -d' ' -f1; }      # dc_name <k>: a
dc_id() { echo "dc-$(dc_name "$1")"; }                       # dc_id <k>: dc-a
dc_etcd_port() { echo $((B + 50 + $1)); }
dc_etcd() { echo "http://127.0.0.1:$(dc_etcd_port "$1")"; }
dc_etcd_name() { echo "$NAME-$(dc_name "$1")"; }
dc_admin_port() { if (($1 == 1)); then echo $((B + 80)); else echo $((B + 60 + $1)); fi; }
dc_ready_port() { if (($1 == 1)); then echo $((B + 81)); else echo $((B + 65 + $1)); fi; }
dc_ctl() { if (($1 == 1)); then echo controller; else echo "controller-$(dc_name "$1")"; fi; }
dc_index() { # dc_index <name>: k
    local k
    for k in $(seq 1 "$(dc_count)"); do [[ $(dc_name "$k") == "$1" ]] && { echo "$k"; return; }; done
    die "no DC $1 in this stack"
}
dc_of_gw() { # dc_of_gw <n>: the k of gateway n's DC (1 on a plain stack)
    local n=$1 k=0 name c total=0
    dc_stack || { echo 1; return; }
    while read -r name c; do
        k=$((k + 1)) total=$((total + c))
        ((n <= total)) && { echo "$k"; return; }
    done <"$S/dcs"
    die "gateway $n is in no DC"
}

pid_of() { cat "$S/$1.pid" 2>/dev/null || true; }
running() {
    local p
    p=$(pid_of "$1")
    [[ -n $p ]] && kill -0 "$p" 2>/dev/null
}
readyz_port() {
    case $1 in
    controller) echo $((B + 81)) ;; worker) echo $((B + 82)) ;; gw[1-9]) port "${1#gw}" readyz ;;
    controller-*) dc_ready_port "$(dc_index "${1#controller-}")" ;;
    esac
}
ready() {
    local p
    p=$(readyz_port "$1")
    for _ in $(seq 1 240); do
        curl -fsS -o /dev/null "http://127.0.0.1:$p/readyz" 2>/dev/null && return 0
        running "$1" || return 1
        sleep 0.5
    done
    return 1
}
gateways() { cat "$S/gateways" 2>/dev/null || echo 1; }

write_configs() {
    local n=$1 i k dc=dc-a seeds=$ETCD global= dc1=dc-a
    if dc_stack; then
        dc1=$(dc_id 1)
        global="\"$ETCD\""
        for k in $(seq 2 "$(dc_count)"); do
            cat >"$S/$(dc_ctl "$k").toml" <<EOF
[node]
dc = "$(dc_id "$k")"
id = "live-ctl-$(dc_name "$k")"
[meta]
dc_seeds = ["$(dc_etcd "$k")"]
global_seeds = [$global]
deployment_id = "sprig-live"
[controller]
workload_key_file = "$ROOT/deploy/compose/workload-keys.dev"
[telemetry]
bootstrap_log_level = "${SPRIG_LIVE_LOG:-info}"
log_format = "pretty"
bootstrap_addr = "127.0.0.1:$(dc_ready_port "$k")"
EOF
        done
        seeds=$(dc_etcd 1)
    fi
    cat >"$S/controller.toml" <<EOF
[node]
dc = "$dc1"
id = "live-ctl-1"
[meta]
dc_seeds = ["$seeds"]
global_seeds = [$global]
deployment_id = "sprig-live"
[controller]
bootstrap = true
workload_key_file = "$ROOT/deploy/compose/workload-keys.dev"
[telemetry]
bootstrap_log_level = "${SPRIG_LIVE_LOG:-info}"
log_format = "pretty"
bootstrap_addr = "127.0.0.1:$((B + 81))"
EOF
    for i in $(seq 1 "$n"); do
        if dc_stack; then
            k=$(dc_of_gw "$i")
            dc=$(dc_id "$k") seeds=$(dc_etcd "$k")
        fi
        cat >"$S/gw$i.toml" <<EOF
[node]
dc = "$dc"
id = "live-gw-$i"
[meta]
dc_seeds = ["$seeds"]
global_seeds = [$global]
deployment_id = "sprig-live"
[gateway]
login_mode = "catalog"
advertise_addr = "127.0.0.1"
workload_key_file = "$ROOT/deploy/compose/workload-keys.dev"
[gateway.listen_override]
peer = "127.0.0.1:$(port "$i" peer)"
mysql = "127.0.0.1:$(port "$i" mysql)"
mariadb = "127.0.0.1:$(port "$i" mariadb)"
redis = "127.0.0.1:$(port "$i" redis)"
http = "127.0.0.1:$(port "$i" http)"
mongo = "127.0.0.1:$(port "$i" mongo)"
kafka = "127.0.0.1:$(port "$i" kafka)"
amqp = "127.0.0.1:$(port "$i" amqp)"
bolt = "127.0.0.1:$(port "$i" bolt)"
native = "127.0.0.1:$(port "$i" native)"
[telemetry]
bootstrap_log_level = "${SPRIG_LIVE_LOG:-info}"
log_format = "json"
bootstrap_addr = "127.0.0.1:$(port "$i" readyz)"
EOF
    done
}

start() {
    local name=$1 role cfg extra=()
    case $name in
    controller)
        role=controller cfg=$S/controller.toml extra=("SPRIGDB_CONTROLLER_ADMIN_ADDR=127.0.0.1:$((B + 80))")
        if [[ ${SPRIG_LIVE_RAFT_TLS:-} == issued ]]; then
            [[ -f $S/ca.key ]] || (umask 077 && od -An -N32 -tx1 /dev/urandom | tr -d ' \n' >"$S/ca.key")
            extra+=("SPRIGDB_CA_KEY_FILE=$S/ca.key")
        fi
        # A DC stack's controllers confirm DC-lease grants when self-fencing
        # is on (SE2104), as its gateways fence at the unit; they run the N3
        # loops (the standby loop, SE2102) and stand for the global leader,
        # whose dc_registry marks a joining DC active.
        dc_stack && extra+=(SPRIGDB_ENGINE_MULTI_DC=true SPRIGDB_CONTROLLER_GLOBAL_CANDIDATE=true)
        ;;
    # Another DC's controller (a DC stack).
    controller-*)
        role=controller cfg=$S/$name.toml
        extra=("SPRIGDB_CONTROLLER_ADMIN_ADDR=127.0.0.1:$(dc_admin_port "$(dc_index "${name#controller-}")")"
            SPRIGDB_ENGINE_MULTI_DC=true SPRIGDB_CONTROLLER_GLOBAL_CANDIDATE=true)
        ;;
    # The worker reads the controller's file under its own node id.
    worker) role=worker cfg=$S/controller.toml extra=(SPRIGDB_NODE_ID=live-wkr-1
        "SPRIGDB_TELEMETRY_BOOTSTRAP_ADDR=127.0.0.1:$((B + 82))") ;;
    gw[1-9])
        role=gateway cfg=$S/$name.toml
        local n=${name#gw} peers
        peers=$(for i in $(seq 1 "$(gateways)"); do printf '%s=127.0.0.1:%s,' "$i" "$(port "$i" raft)"; done)
        # engine-N may link to a volume of its own (m10follow's capped volumes):
        # a link whose target is gone (an unmounted volume) is reported, and
        # the gateway isn't started on some other disk instead (SE2122).
        if [[ -L $S/engine-$n && ! -d $S/engine-$n ]]; then
            echo "stack: WARNING engine-$n links to $(readlink "$S/engine-$n"), which is gone: not starting $name" >&2
            return 1
        fi
        mkdir -p "$S/engine-$n"
        : >>"$S/cut-$n"
        # SE2029: the development KEK beside the data is allowed here
        # (SPRIGDB_KEK_DEV= with no value checks the refusal).
        extra=(SPRIGDB_GATEWAY_ADVERTISE_ADDR=127.0.0.1 "SPRIGDB_ENGINE_DIR=$S/engine-$n" "SPRIGDB_KEK_DEV=${SPRIGDB_KEK_DEV-allow}"
            SPRIGDB_ENGINE_MB="${SPRIG_LIVE_ENGINE_MB:-256}"
            "SPRIGDB_ENGINE_RAFT_ID=$n" "SPRIGDB_ENGINE_RAFT_PEERS=${peers%,}"
            "SPRIGDB_ENGINE_RAFT_LISTEN=127.0.0.1:$(port "$n" raft)"
            "SPRIGDB_ENGINE_RAFT_CUT_FILE=$S/cut-$n")
        # SE2569: on a test cluster, a file of unit ids whose apply this
        # gateway holds back (a stale copy, for reference_reads_live).
        if [[ ${SPRIGDB_ENGINE_INSECURE_CLUSTER:-} == true ]]; then
            : >>"$S/hold-apply-$n"
            extra+=("SPRIGDB_TEST_HOLD_APPLY_FILE=$S/hold-apply-$n")
        fi
        # WAN delay between DCs (and stack.sh link): a delay file per gateway.
        if dc_stack || [[ ${SPRIG_LIVE_LINK_DELAY:-0} == 1 ]]; then
            : >>"$S/delay-$n"
            extra+=("SPRIGDB_TEST_LINK_DELAY_FILE=$S/delay-$n" SPRIGDB_ENGINE_INSECURE_CLUSTER=true)
        fi
        dc_stack && extra+=(SPRIGDB_ENGINE_MULTI_DC=true)
        [[ -n ${SPRIG_LIVE_PLACEMENT:-} ]] && extra+=("SPRIGDB_ENGINE_PLACEMENT=$SPRIG_LIVE_PLACEMENT")
        [[ -n ${SPRIG_LIVE_RAFT_SYNC_PIPELINE:-} ]] &&
            extra+=("SPRIGDB_ENGINE_RAFT_SYNC_PIPELINE=$SPRIG_LIVE_RAFT_SYNC_PIPELINE")
        extra+=("SPRIGDB_ENGINE_BLOB_POOL_FILES=${SPRIG_LIVE_BLOB_POOL_FILES:-2}")
        if [[ ${SPRIG_LIVE_RAFT_TLS:-} == issued ]]; then
            extra+=("SPRIGDB_ENGINE_RAFT_TLS_DIR=$S/raft-tls-$n" SPRIGDB_ENGINE_RAFT_TLS_ISSUED=on
                SPRIGDB_ENGINE_INSECURE_CLUSTER=false)
        fi
        if [[ -n ${SPRIG_LIVE_BACKUP_DIR:-} ]]; then
            # One backup location and key for every gateway, as a replicated
            # engine needs (SE762).
            mkdir -p "$SPRIG_LIVE_BACKUP_DIR/store"
            [[ -f $SPRIG_LIVE_BACKUP_DIR/backup.key ]] || (umask 077 &&
                od -An -N32 -tx1 /dev/urandom | tr -d ' \n' >"$SPRIG_LIVE_BACKUP_DIR/backup.key")
            extra+=("SPRIGDB_BACKUP_LOCATION=$SPRIG_LIVE_BACKUP_DIR/store"
                "SPRIGDB_BACKUP_KEY_FILE=$SPRIG_LIVE_BACKUP_DIR/backup.key")
        fi
        ;;
    *) die "unknown process $name" ;;
    esac
    [[ -f $cfg ]] || die "$cfg is missing: run up first"
    if running "$name"; then
        say "$name already running"
        return
    fi
    [[ -x $BIN/sprigdb ]] || die "no $BIN/sprigdb: build it (cargo build -p sprigdb -p sprigctl) or set SPRIG_LIVE_BIN"
    # The process itself is the background job (env and nohup exec it), so
    # its pid is the one stop and kill signal.
    (
        cd "$ROOT" || exit 1
        env "${extra[@]}" nohup "$BIN/sprigdb" --config "$cfg" "$role" >>"$S/$name.log" 2>&1 </dev/null &
        echo $! >"$S/$name.pid"
    )
    say "$name started (pid $(pid_of "$name"))"
}
stop() {
    local p
    p=$(pid_of "$1")
    [[ -n $p ]] && kill -TERM "$p" 2>/dev/null || true
    for _ in $(seq 1 60); do
        running "$1" || break
        sleep 0.5
    done
    running "$1" && kill -KILL "$(pid_of "$1")" 2>/dev/null
    rm -f "$S/$1.pid"
}
signal() {
    local p
    p=$(pid_of "$2")
    [[ -n $p ]] || die "$2 isn't running"
    kill "-$1" "$p"
}
kill9() {
    local p
    p=$(pid_of "$1")
    [[ -n $p ]] && kill -KILL "$p" 2>/dev/null || true
    rm -f "$S/$1.pid"
}

# etcd_up <container> <port>: a new etcd container, or the stopped one again.
etcd_up() {
    if ! docker inspect "$1" >/dev/null 2>&1; then
        docker run -d --name "$1" --memory 256m -p "127.0.0.1:$2:2379" \
            quay.io/coreos/etcd:v3.6.5 etcd --name=etcd-0 --data-dir=/etcd-data \
            --listen-client-urls=http://0.0.0.0:2379 --advertise-client-urls="http://127.0.0.1:$2" \
            --auto-compaction-mode=periodic --auto-compaction-retention=1h >/dev/null
    else
        docker start "$1" >/dev/null
    fi
    for _ in $(seq 1 60); do
        curl -fsS "http://127.0.0.1:$2/health" >/dev/null 2>&1 && return
        sleep 0.5
    done
}

# dcs_parse <a:3,b:3,w:1>: writes $S/dcs; prints the gateways in all.
dcs_parse() {
    local kv name c total=0 seen=" "
    : >"$S/dcs.new"
    for kv in ${1//,/ }; do
        name=${kv%%:*} c=${kv#*:}
        [[ $name =~ ^[a-z][a-z0-9]{0,7}$ && $c =~ ^[0-9]$ && $kv == *:* ]] || die "--dcs: $kv is not name:gateways (e.g. a:3)"
        [[ $seen == *" $name "* ]] && die "--dcs: DC $name twice"
        seen+="$name " total=$((total + c))
        echo "$name $c" >>"$S/dcs.new"
    done
    local k
    k=$(wc -l <"$S/dcs.new" | tr -d ' ')
    ((k >= 2 && k <= 4)) || die "--dcs: 2 to 4 DCs"
    ((total >= 1 && total <= 9)) || die "--dcs: 1 to 9 gateways in all"
    [[ $(sed -n 1p "$S/dcs.new" | cut -d' ' -f2) != 0 ]] || die "--dcs: the first DC needs a gateway"
    echo "$total"
}

# The DC stack's own up: etcds, controllers, DCs registered, delay files, gateways.
up_dcs() {
    local n=$1 k i
    if ! docker inspect "$NAME" >/dev/null 2>&1; then
        local old
        for old in "$S"/engine-* "$S"/raft-tls-*; do
            [[ -d $old ]] || continue
            # A linked engine dir is emptied and the link kept (SE2122), as in a plain up;
            # issued Raft certificates came from the old etcd's CA.
            if [[ -L $old ]]; then find "$old/" -mindepth 1 -delete; else rm -rf "$old"; fi
            say "cleared $(basename "$old"): its meta store went with the old etcd"
        done
        rm -f "$S/tenants"
        for k in $(seq 1 "$(dc_count)"); do docker rm -f "$(dc_etcd_name "$k")" >/dev/null 2>&1 || true; done
    fi
    etcd_up "$NAME" "$ETCD_PORT"
    for k in $(seq 1 "$(dc_count)"); do etcd_up "$(dc_etcd_name "$k")" "$(dc_etcd_port "$k")"; done
    stack_settings
    start controller
    ready controller || {
        tail -30 "$S/controller.log"
        die "the controller didn't become ready"
    }
    wait_dc_leader "$(dc_id 1)"
    for k in $(seq 2 "$(dc_count)"); do
        local kind=full
        [[ $(sed -n "${k}p" "$S/dcs" | cut -d' ' -f2) == 0 ]] && kind=witness
        ctl dc register "$(dc_id "$k")" --kind "$kind" >/dev/null 2>&1 || true
        start "$(dc_ctl "$k")"
        ready "$(dc_ctl "$k")" || {
            tail -30 "$S/$(dc_ctl "$k").log"
            die "$(dc_ctl "$k") didn't become ready"
        }
        wait_dc_leader "$(dc_id "$k")"
    done
    write_delays
    for i in $(seq 1 "$n"); do start "gw$i"; done
    for i in $(seq 1 "$n"); do
        ready "gw$i" || {
            tail -30 "$S/gw$i.log"
            die "gw$i didn't become ready"
        }
    done
    if [[ ${SPRIG_LIVE_WORKER:-0} == 1 ]]; then
        start worker
        ready worker || {
            tail -30 "$S/worker.log"
            die "the worker didn't become ready"
        }
    fi
    say "up: DCs $(tr '\n' ' ' <"$S/dcs")($n gateways); WAN $(cat "$S/wan" 2>/dev/null || echo none); gw1 mysql 127.0.0.1:$(port 1 mysql), admin $ADMIN, state $S"
}

wait_dc_leader() {
    for _ in $(seq 1 60); do
        ctl -o json dc show "$1" 2>/dev/null | jq -e '.leader != null' >/dev/null && return
        sleep 0.5
    done
}

# The settings every stack writes at up.
stack_settings() {
    set_global tenant.id_min "$ID_BASE"
    set_global tenant.id_max "$((ID_BASE + 99999))"
    set_dc tls.bundles.default.cert_path "\"$ROOT/deploy/compose/gateway-certs/server.pem\""
    set_dc tls.bundles.default.key_path "\"$ROOT/deploy/compose/gateway-certs/server-key.pem\""
    for l in mysql mariadb redis mongo bolt native; do set_dc "listener.$l.tls" '"optional"'; done
    for l in redis http mongo kafka amqp bolt native; do set_dc "listener.$l.enabled" true; done
    for l in http kafka amqp; do set_dc "listener.$l.tls" '"off"'; done
    set_dc listener.https.enabled false
    set_dc listener.amqps.enabled false
    # SPRIG_LIVE_SELF_FENCE=1: self-fencing on (run.sh dc-fence, SE2104).
    if [[ ${SPRIG_LIVE_SELF_FENCE:-0} == 1 ]]; then set_dc failover.self_fence true; else set_dc failover.self_fence false; fi
}

# --- link delays (delay files) ---------------------------------------------------
# $S/wan: round trips between DCs (a-b=30,a-w=60); $S/links: "i j ms" per gateway pair.
rtt_dcs() { # rtt_dcs <name> <name>: ms
    local kv
    [[ $1 == "$2" ]] && { echo 0; return; }
    for kv in $(tr ',' ' ' <"$S/wan" 2>/dev/null); do
        case ${kv%%=*} in "$1-$2" | "$2-$1") echo "${kv#*=}"; return ;; esac
    done
    echo 0
}
rtt_link() { awk -v a="$1" -v b="$2" '($1 == a && $2 == b) || ($1 == b && $2 == a) { v = $3 } END { print v + 0 }' "$S/links" 2>/dev/null || echo 0; }
gw_dc_name() { if dc_stack; then dc_name "$(dc_of_gw "$1")"; else echo a; fi; }
# Every gateway's delay file: half of each round trip, per peer by Raft id and peer address
# (written whole, then moved: the gateways re-read it every 100 ms).
write_delays() {
    local n m total rtt
    total=$(gateways)
    for n in $(seq 1 "$total"); do
        {
            echo "# gw$n's one-way delays (stack.sh wan / link): Raft id or peer address, ms"
            for m in $(seq 1 "$total"); do
                [[ $m == "$n" ]] && continue
                rtt=$(($(rtt_dcs "$(gw_dc_name "$n")" "$(gw_dc_name "$m")") + $(rtt_link "$n" "$m")))
                ((rtt > 0)) || continue
                echo "$m $((rtt / 2))"
                echo "127.0.0.1:$(port "$m" peer) $((rtt / 2))"
            done
        } >"$S/delay-$n.new"
        mv "$S/delay-$n.new" "$S/delay-$n"
    done
}
wan() {
    case ${1:?wan <a-b=30,...>|off} in
    off) rm -f "$S/wan" ;;
    *)
        local kv
        for kv in ${1//,/ }; do [[ $kv =~ ^[a-z][a-z0-9]*-[a-z][a-z0-9]*=[0-9]+$ ]] || die "wan: $kv is not a-b=<ms>"; done
        echo "$1" >"$S/wan"
        ;;
    esac
    write_delays
    say "wan: $(cat "$S/wan" 2>/dev/null || echo off)"
}
link() {
    local a=${1:?link gwI gwJ <ms>|off} b=${2:?link gwI gwJ <ms>|off} ms=${3:?link gwI gwJ <ms>|off}
    a=${a#gw} b=${b#gw}
    [[ $a =~ ^[1-9]$ && $b =~ ^[1-9]$ && $a != "$b" ]] || die "link: two different gateways gw1..gw9"
    touch "$S/links"
    awk -v a="$a" -v b="$b" '!(($1 == a && $2 == b) || ($1 == b && $2 == a))' "$S/links" >"$S/links.new"
    [[ $ms == off ]] || { [[ $ms =~ ^[0-9]+$ ]] || die "link: ms or off"; echo "$a $b $ms" >>"$S/links.new"; }
    mv "$S/links.new" "$S/links"
    write_delays
    say "link gw$a-gw$b: ${ms}"
}

up() {
    local n=1 dcs= wan_spec= i
    while (($#)); do
        case $1 in
        --dcs) dcs=${2:?--dcs a:3,b:3,w:1}; shift 2 ;;
        --wan) wan_spec=${2:?--wan a-b=30,...}; shift 2 ;;
        *) n=$1; shift ;;
        esac
    done
    need docker
    need curl
    need jq
    if [[ -n $dcs ]]; then
        n=$(dcs_parse "$dcs")
        if dc_stack && ! cmp -s "$S/dcs" "$S/dcs.new"; then
            rm -f "$S/dcs.new"
            die "a stack with other DCs is here: run down first"
        fi
        if ! dc_stack && docker inspect "$NAME" >/dev/null 2>&1; then
            rm -f "$S/dcs.new"
            die "a plain stack is here: run down first"
        fi
        mv "$S/dcs.new" "$S/dcs"
        [[ -n $wan_spec ]] && echo "$wan_spec" >"$S/wan"
        echo "$n" >"$S/gateways"
        write_configs "$n"
        up_dcs "$n"
        return
    fi
    [[ -n $wan_spec ]] && die "--wan needs --dcs (or use stack.sh link)"
    dc_stack && die "a DC stack is here: run down first"
    [[ $n =~ ^[1-9]$ ]] || die "1 to 9 gateways"
    echo "$n" >"$S/gateways"
    write_configs "$n"
    [[ ${SPRIG_LIVE_LINK_DELAY:-0} == 1 ]] && write_delays
    if ! docker inspect "$NAME" >/dev/null 2>&1; then
        # A new etcd is a new meta store: the engines' data from before (`down`
        # removed the old etcd) belongs to tenants it doesn't know. Their ids
        # come again from its counter while each gateway drops the old units
        # with Raft tombstones, and a new shard unit created under a reused id
        # never elects over them (SE1824). The engines start empty instead;
        # logs stay. Issued Raft certificates came from the old etcd's CA:
        # the nodes ask the new one.
        local old
        for old in "$S"/engine-* "$S"/raft-tls-*; do
            [[ -d $old ]] || continue
            # A linked engine dir (its own volume) is emptied and the link
            # kept: removing the link put the engine on this machine's disk
            # (SE2122).
            if [[ -L $old ]]; then
                find "$old/" -mindepth 1 -delete
            else
                rm -rf "$old"
            fi
            say "cleared $(basename "$old"): its meta store went with the old etcd"
        done
        rm -f "$S/tenants"
        docker run -d --name "$NAME" --memory 256m -p "127.0.0.1:$ETCD_PORT:2379" \
            quay.io/coreos/etcd:v3.6.5 etcd --name=etcd-0 --data-dir=/etcd-data \
            --listen-client-urls=http://0.0.0.0:2379 --advertise-client-urls="$ETCD" \
            --auto-compaction-mode=periodic --auto-compaction-retention=1h >/dev/null
    else
        docker start "$NAME" >/dev/null
    fi
    for _ in $(seq 1 60); do
        curl -fsS "$ETCD/health" >/dev/null 2>&1 && break
        sleep 0.5
    done
    set_global tenant.id_min "$ID_BASE"
    set_global tenant.id_max "$((ID_BASE + 99999))"
    set_dc tls.bundles.default.cert_path "\"$ROOT/deploy/compose/gateway-certs/server.pem\""
    set_dc tls.bundles.default.key_path "\"$ROOT/deploy/compose/gateway-certs/server-key.pem\""
    for l in mysql mariadb redis mongo bolt native; do set_dc "listener.$l.tls" '"optional"'; done
    for l in redis http mongo kafka amqp bolt native; do set_dc "listener.$l.enabled" true; done
    for l in http kafka amqp; do set_dc "listener.$l.tls" '"off"'; done
    set_dc listener.https.enabled false
    set_dc listener.amqps.enabled false
    set_dc failover.self_fence false
    start controller
    ready controller || {
        tail -30 "$S/controller.log"
        die "the controller didn't become ready"
    }
    for _ in $(seq 1 60); do
        ctl -o json dc show dc-a 2>/dev/null | jq -e '.leader != null' >/dev/null && break
        sleep 0.5
    done
    for i in $(seq 1 "$n"); do start "gw$i"; done
    for i in $(seq 1 "$n"); do
        ready "gw$i" || {
            tail -30 "$S/gw$i.log"
            die "gw$i didn't become ready"
        }
    done
    if [[ ${SPRIG_LIVE_WORKER:-0} == 1 ]]; then
        start worker
        ready worker || {
            tail -30 "$S/worker.log"
            die "the worker didn't become ready"
        }
    fi
    say "up: $n gateway(s); gw1 mysql 127.0.0.1:$(port 1 mysql), admin $ADMIN, state $S"
}

tenant() {
    local t=${1:?tenant name} pw=${2:-sprig-live-app} parent=${3:-} id
    ctl tenant create "$t" ${parent:+--under "$parent"} --yes >/dev/null 2>&1 || true
    id=$(ctl -o json tenant show "$t" | jq -r '.tenant_id // .id')
    if ((id < ID_BASE || id > ID_BASE + 99999)); then die "tenant $t has id $id, outside $ID_BASE..+99999"; fi
    for _ in $(seq 1 20); do
        ctl tenant user add "$t" app --password "$pw" --native --if-not-exists --yes >/dev/null 2>&1 && break
        sleep 2
    done
    ctl settings set auth.mysql_native_password true --scope "tenant:$t" --reason live-stack --yes >/dev/null 2>&1 || true
    echo "$t $id" >>"$S/tenants"
    say "tenant $t ($id), login $t.app"
}

env_lines() {
    local t=${1:-live} pw=${2:-sprig-live-app} n i k
    n=$(gateways)
    if dc_stack; then
        echo "SPRIG_LIVE_DCS=$(for k in $(seq 1 "$(dc_count)"); do dc_id "$k"; done | paste -sd, -)"
        for k in $(seq 1 "$(dc_count)"); do
            echo "SPRIG_LIVE_$(dc_name "$k" | tr '[:lower:]' '[:upper:]')_ETCD=$(dc_etcd "$k")"
            echo "SPRIG_LIVE_$(dc_name "$k" | tr '[:lower:]' '[:upper:]')_ADMIN=http://127.0.0.1:$(dc_admin_port "$k")"
        done
        for i in $(seq 1 "$n"); do echo "SPRIG_LIVE_GW${i}_DC=$(dc_id "$(dc_of_gw "$i")")"; done
    fi
    echo "SPRIG_LIVE_ETCD=$ETCD"
    echo "SPRIG_LIVE_ADMIN=$ADMIN"
    echo "SPRIG_LIVE_SPRIGCTL=$BIN/sprigctl --endpoint $ADMIN"
    echo "SPRIG_LIVE_TENANT=$t"
    echo "SPRIG_LIVE_USER=$t.app"
    echo "SPRIG_LIVE_PASSWORD=$pw"
    for i in $(seq 1 "$n"); do
        for l in mysql mariadb redis mongo http kafka amqp bolt native; do
            echo "SPRIG_LIVE_GW${i}_$(echo "$l" | tr '[:lower:]' '[:upper:]')=127.0.0.1:$(port "$i" "$l")"
        done
    done
}

# Every process this stack may run, controllers last (down stops them in reverse).
procs() {
    local k
    echo worker gw9 gw8 gw7 gw6 gw5 gw4 gw3 gw2 gw1
    if dc_stack; then for k in $(seq "$(dc_count)" -1 2); do dc_ctl "$k"; done; fi
    echo controller
}
status() {
    local p k
    for p in controller $(dc_stack && for k in $(seq 2 "$(dc_count)"); do dc_ctl "$k"; done) worker gw1 gw2 gw3 gw4 gw5 gw6 gw7 gw8 gw9; do
        if running "$p"; then echo "$p up $(pid_of "$p")"; elif [[ -f $S/$p.toml || -f $S/$p.pid ]]; then echo "$p down"; fi
    done
    docker inspect -f '{{.State.Status}}' "$NAME" 2>/dev/null | sed "s/^/$NAME /" || true
    if dc_stack; then
        for k in $(seq 1 "$(dc_count)"); do
            docker inspect -f '{{.State.Status}}' "$(dc_etcd_name "$k")" 2>/dev/null | sed "s/^/$(dc_etcd_name "$k") /" || true
        done
    fi
}
down() {
    local p k
    for p in $(procs); do running "$p" && stop "$p"; rm -f "$S/$p.pid"; done
    docker rm -f "$NAME" >/dev/null 2>&1 || true
    # Every DC tier's etcd ($NAME-<dc>), even one an interrupted up left behind.
    docker ps -a --format '{{.Names}}' | grep "^$NAME-" | xargs -r docker rm -f >/dev/null 2>&1 || true
    if dc_stack; then
        rm -f "$S/dcs" "$S/wan" "$S/links" "$S"/gw[1-9].toml "$S"/controller-*.toml "$S"/delay-[1-9]
    fi
    say "down"
}

cmd=${1:-status}
shift || true
case $cmd in
up) up "$@" ;;
wan) wan "$@" ;;
link) link "$@" ;;
delays)
    set -- "${1:-}"
    for f in "$S"/delay-${1#gw}*; do
        [[ $f == *.new ]] && continue [[ -f $f ]] && { echo "== $(basename "$f")"; cat "$f"; }; done
    ;;
tenant) tenant "$@" ;;
env) env_lines "$@" ;;
start)
    start "$1"
    ready "$1"
    ;;
stop) stop "$1" ;;
kill) kill9 "$1" ;;
pause) signal STOP "$1" ;;
cont) signal CONT "$1" ;;
status) status ;;
down) down ;;
purge)
    down
    rm -rf "$S"
    ;;
ctl) ctl "$@" ;;
ctlat)
    dc_stack || die "ctlat: not a DC stack"
    k=$(dc_index "${1:?ctlat <dc> <sprigctl args>}")
    shift
    "$BIN/sprigctl" --endpoint "http://127.0.0.1:$(dc_admin_port "$k")" "$@"
    ;;
port) port "$@" ;;
setdc)
    if [[ ${2:-} == - ]]; then unset_dc "${1:?key}"; else set_dc "${1:?key}" "${2:?json value}"; fi
    ;;
*) die "unknown command $cmd (up, tenant, env, start, stop, kill, pause, cont, status, down, purge, ctl, port, setdc, wan, link, delays, ctlat)" ;;
esac
