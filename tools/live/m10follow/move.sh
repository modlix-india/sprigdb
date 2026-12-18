#!/usr/bin/env bash
# move.sh <bindir> <MB> <tag> (run from the repo root on a Linux build VM; M10F_NAME (default m10f) names its
# volumes, cgroups and /build/<name> dir, which must hold the stack (SPRIG_LIVE_STATE=/build/<name>/...); from lead-m10's and m10stall's move.sh; m10follow adds rss.txt,
# the transport's drop/late lines and each RocksDB LOG with rlog.py's summary): 4 gateways (placement on: a unit
# on 3), tenant nmw loaded with <MB> of 256 KB Redis values, then a planned move of its unit under 4 writers
# (movetest.py; MT_PROTO=redis|sql). With MS_VOL=1 (default) each gateway's engine dir is on a volume of its own
# (vol.sh) and its I/O on that volume is capped like an OCI gate volume (VOL_MBPS 120, VOL_IOPS 15000; 0: no cap).
# P10_CPUS (default 8, as the OCI A1 VMs; 0: no cap) caps each gateway's CPUs. Samples every gateway's io.stat and
# io.pressure every 250 ms (iosample.txt). Reports the move, the max writer gap, p99, missing writes; per gateway slow
# turns, snapshots built / restored; then gaps.py. Logs in ../out/<tag>/.
set -uo pipefail
M=$(cd "$(dirname "$0")" && pwd)
N=${M10F_NAME:-m10f}
[[ $N =~ ^[a-z][a-z0-9]{0,15}$ ]] || { echo "bad M10F_NAME $N"; exit 2; }
export M10F_NAME=$N
W=$(dirname "${SPRIG_LIVE_STATE:?}")
S=$SPRIG_LIVE_STATE
sed 's/bootstrap_log_level = "info"/bootstrap_log_level = "${SPRIG_LIVE_LOG:-info}"/' tools/live/stack.sh > "$W/stack.sh"
sed -i 's#^ROOT=.*#ROOT=$(pwd)#' "$W/stack.sh"
# par2 (11 Dec, SE2122): before it, stack.sh's `up` with a new etcd cleared engine-N with `rm -rf` (SE1824, ~7 Dec),
# deleting the engine-N -> mnt/N/engine link, and start() made a plain engine-N on /build: every engine and Raft log
# ran on the build VM's shared disk, not its capped volume. stack.sh now empties a linked dir and keeps the link.
grep -q 'if \[\[ -L \$old \]\]' "$W/stack.sh" || { echo "move.sh: this stack.sh removes linked engine dirs (before SE2122)"; exit 1; }
chmod +x "$W/stack.sh"
# on_vols: every engine-N must resolve to its own volume's mount, or the run measures the wrong disk.
on_vols() {
  ((VOL)) || return 0
  local n m
  for n in 1 2 3 4; do
    m=$(findmnt -no TARGET -T "$S/engine-$n/" 2>/dev/null)
    [[ $m == "$W/mnt/$n" ]] || { echo "$(ts) FATAL engine-$n is on '${m:-?}', not $W/mnt/$n ($1)"; return 1; }
  done
}
export SPRIG_LIVE_BIN=$1 SPRIG_LIVE_PLACEMENT=on SPRIG_LIVE_ENGINE_MB=${P10_ENGINE_MB:-1024}
export NM_TENANT=nmw NM_PW=nmove-app-1
export SPRIG_LIVE_LOG=${SPRIG_LIVE_LOG:-info,sprig_gateway::ops::moves=debug}
ST=$W/stack.sh
B=$SPRIG_LIVE_PORT
ts() { date -u +%FT%TZ; }
CPUS=${P10_CPUS:-8} VOL=${MS_VOL:-1} MBPS=${VOL_MBPS:-120} IOPS=${VOL_IOPS:-15000}
cg() { echo "/sys/fs/cgroup/$N-$1"; }
$ST purge >/dev/null 2>&1 || true
for n in gw1 gw2 gw3 gw4; do sudo rmdir "$(cg $n)" 2>/dev/null || true; done
mkdir -p "$S"
# MS_LOGVOL=1 (par2, SE2125): each gateway's Raft log (engine-N/raft-repl) on a second volume of its own (vol N+4,
# same caps and burst credits), as an operator could deploy it; moved there while the gateway is stopped for its
# in-cgroup restart (stack.sh's `up` empties a linked engine dir, link included).
LOGV=${MS_LOGVOL:-0}
((LOGV)) && export VOL_COUNT=8
((LOGV)) && [[ ${MS_RESTART_IN_CG:-1} == 0 || -z ${MS_RESTART_IN_CG-x} ]] && { echo "MS_LOGVOL needs the in-cgroup restart"; exit 2; }
if ((VOL)); then
  bash "$M/vol.sh" up || exit 1
  for n in 1 2 3 4; do rm -rf "$W/mnt/$n/engine"; mkdir -p "$W/mnt/$n/engine"; ln -sfn "$W/mnt/$n/engine" "$S/engine-$n"; done
fi
$ST up 4 >/dev/null || exit 1
on_vols "after up" || exit 1
for n in 1 2 3 4; do
  c=$(cg gw$n); sudo mkdir -p "$c"
  ((CPUS > 0)) && echo "$((CPUS * 100000)) 100000" | sudo tee "$c/cpu.max" >/dev/null
  # MEM_MB: each gateway's memory cap (cgroup memory.max; 0 or unset: none), so the memory governor sizes to it.
  # The RAM volume's pages (tmpfs, written by the loop device's worker on the gateway's behalf) are charged to this
  # cgroup and can't be reclaimed: with MEM_PLUS_VOL=1 memory.max is MEM_MB plus VOL_GB, so the gateway itself still
  # has about MEM_MB (par2, 12 Dec: r2 at 12 GB was OOM-killed with 1.3 GB of anon and ~10 GB of volume charged).
  mm_mb=$(( ${MEM_MB:-0} + ( ${MEM_PLUS_VOL:-0} == 1 && VOL ? ${VOL_GB:-10} * 1024 : 0 ) ))
  ((${MEM_MB:-0} > 0)) && echo "${mm_mb}M" | sudo tee "$c/memory.max" >/dev/null
  v=VOL_MBPS_GW$n; mb=${!v:-$MBPS}   # VOL_MBPS_GWn: one gateway's own cap (a slow target: a forced slow restore)
  if ((VOL && mb > 0)); then
    mm=$(bash "$M/vol.sh" devs | awk -v n=$n '$1 == n {print $2}')
    echo "$mm rbps=$((mb * 1000000)) wbps=$((mb * 1000000)) riops=$IOPS wiops=$IOPS" | sudo tee "$c/io.max" >/dev/null
    if ((LOGV)); then
      lm=$(bash "$M/vol.sh" devs | awk -v n=$((n + 4)) '$1 == n {print $2}')
      echo "$lm rbps=$((mb * 1000000)) wbps=$((mb * 1000000)) riops=$IOPS wiops=$IOPS" | sudo tee "$c/io.max" >/dev/null
    fi
    ((mb != MBPS)) && echo "$(ts) gw$n capped at $mb MB/s"
  fi
  cat "$S/gw$n.pid" | sudo tee "$c/cgroup.procs" >/dev/null
done
# VOL_BURST_MB (par2): OCI-like burst credits on each volume (burst.py): writes at VOL_BURST_MB while credits last,
# then VOL_MBPS; VOL_BUCKET_MB credits (default 1024). Started before the restart so the engine's volume probe sees
# the burst as on OCI (314-334 MB/s there). burst.txt logs each change.
BURST=${VOL_BURST_MB:-0}
if ((VOL && BURST > 0)); then
  bv=(); for n in 1 2 3 4; do bv+=("$(cg gw$n)=$(bash "$M/vol.sh" devs | awk -v n=$n '$1 == n {print $2}')"); done
  ((LOGV)) && for n in 1 2 3 4; do bv+=("$(cg gw$n)=$(bash "$M/vol.sh" devs | awk -v n=$((n + 4)) '$1 == n {print $2}')"); done
  rm -f "$S/burst.stop" "$S/burst.txt"
  sudo nohup python3 "$M/burst.py" --prefix "$N" "${bv[@]}" --sustained "$MBPS" --burst "$BURST" --bucket "${VOL_BUCKET_MB:-1024}" \
    --iops "$IOPS" --log "$S/burst.txt" --stop "$S/burst.stop" >/dev/null 2>&1 &
  trap 'touch "$S/burst.stop"' EXIT
  sleep 0.5; echo "$(ts) burst credits on: $BURST MB/s over $MBPS, bucket ${VOL_BUCKET_MB:-1024} MB"
fi
# Restarted inside their cgroups, so what a gateway measures at start (SE1539: its engine volume's write rate for
# the compaction pacing) is the capped volume, as on the cloud.
if [[ -n ${MS_RESTART_IN_CG:-1} && ${MS_RESTART_IN_CG:-1} != 0 ]]; then
  for n in 1 2 3 4; do
    c=$(cg gw$n)
    $ST stop gw$n >/dev/null 2>&1
    if ((LOGV)); then
      r=$W/mnt/$n/engine/raft-repl lv=$W/mnt/$((n + 4))
      [[ -L $r ]] || { rm -rf "$lv/raft-repl"; mv "$r" "$lv/raft-repl" && ln -sfn "$lv/raft-repl" "$r"; }
      [[ $(findmnt -no TARGET -T "$r/") == "$lv" ]] || { echo "$(ts) FATAL gw$n raft log not on $lv"; exit 1; }
    fi
    bash -c "echo \$\$ | sudo tee $c/cgroup.procs >/dev/null; exec $ST start gw$n" >/dev/null 2>&1 || echo "$(ts) WARN gw$n restart failed"
  done
  for n in 1 2 3 4; do
    for _ in $(seq 1 240); do curl -fsS -o /dev/null "http://127.0.0.1:$($ST port $n readyz)/readyz" 2>/dev/null && break; sleep 0.5; done
  done
  for n in 1 2 3 4; do grep -h "compactions" "$S/gw$n.log" 2>/dev/null | tail -1 | cut -c1-260; done
fi
on_vols "after the restart" || exit 1
echo "$(ts) gateways capped: cpus $CPUS, own volumes $VOL, io ${MBPS} MB/s ${IOPS} IOPS"
# par2: per-thread bytes written by every gateway from its (re)start for MS_EARLY_SECS (default 120 s), so a writer
# that runs at start (OCI 11 Dec: ~32 MiB/s for ~60 s on every node, unknown) is named. $S/threadio-early.txt.
( end=$(( $(date +%s) + ${MS_EARLY_SECS:-120} ))
  while (( $(date +%s) < end )); do
    t=$(date +%s.%N)
    for n in 1 2 3 4; do
      p=$(cat "$S/gw$n.pid" 2>/dev/null) || continue
      for d in /proc/$p/task/*; do
        c=$(cat $d/comm 2>/dev/null) || continue
        w=$(awk '/^write_bytes/ {print $2}' $d/io 2>/dev/null)
        [[ -n $w && $w != 0 ]] && echo "$t gw$n ${c// /_} $w"
      done
    done
    sleep 1
  done > "$S/threadio-early.txt" ) &
$ST tenant nmw nmove-app-1 >/dev/null || exit 1
sleep 3
# MS_IDLE_BEFORE_LOAD: seconds the stack sits idle before the load (a load after an idle spell).
if (( ${MS_IDLE_BEFORE_LOAD:-0} > 0 )); then sleep "$MS_IDLE_BEFORE_LOAD"; echo "$(ts) idle ${MS_IDLE_BEFORE_LOAD} s"; fi
# par2 MS_WTRACE=1 (13 Dec, SE2125): what a RocksDB foreground write waits on (writeoff.bt: WriteImpl calls of
# >= 100 ms and their blocks of >= 20 ms with kernel + user stacks), from before the load to the end of the move; $O/writeoff.txt.
WTPID=
if [[ ${MS_WTRACE:-0} == 1 ]]; then
  sed "s#BIN#$SPRIG_LIVE_BIN/sprigdb#g" "$M/writeoff.bt" > "$S/writeoff.bt"
  sudo TZ=UTC BPFTRACE_MAX_MAP_KEYS=65536 nohup timeout -s INT 2400 bpftrace "$S/writeoff.bt" > "$S/writeoff.txt" 2>&1 &
  WTPID=$!
  sleep 5
fi
LOAD_T0=$(date +%s.%N)
echo "$(ts) loading"
# MS_SPLIT_CMD (par2, SE2126): run this command (e.g. the shard_split_live test binary) instead of the load and the
# move, on the same capped and traced stack, with the tenant's SPRIG_LIVE_* environment; its output goes to split.out.
[[ -z ${MS_SPLIT_CMD:-} ]] && LOAD_LAST=$(python3 "$M/movetest.py" load "$2" 2>&1 | tail -1) && echo "$LOAD_LAST"
LOAD_T1=$(date +%s.%N)
echo "$(ts) loaded"
# MS_SETTLE: seconds to wait after the load before the move (0, as OCI's m10 step), so the load's own Raft-log
# housekeeping (raft-engine purge rewrites on every node, SE1524) can be told apart from the move's.
if (( ${MS_SETTLE:-0} > 0 )); then sleep "$MS_SETTLE"; echo "$(ts) settled ${MS_SETTLE} s"; fi
O=$W/out/$3; mkdir -p "$O"
# MS_DRAIN=1 (m10e, SE2492 (e)): before the writers start, wait until the unit's home (its leader) has drained after the
# load: its volume's writes <= DRAIN_MBPS (5) MB/s in each of DRAIN_HOLD (10) consecutive seconds with no RocksDB flush
# or compaction in flight, at most DRAIN_MAX (900) s (drain.py; per-second trace in $O/drain.txt).
if [[ ${MS_DRAIN:-0} == 1 ]]; then
  h=$(python3 "$M/movetest.py" home 2>/dev/null | tail -1)
  dv=$( ((VOL)) && bash "$M/vol.sh" devs | awk -v n="$h" '$1 == n {print $2}')
  if [[ $h =~ ^[0-9]+$ && -n $dv ]]; then
    DR=$(python3 "$M/drain.py" --dev "$dv" --logs "$S/engine-$h/" --mbps "${DRAIN_MBPS:-5}" --hold "${DRAIN_HOLD:-10}" \
      --max "${DRAIN_MAX:-900}" --out "$O/drain.txt" | tail -1)
  else DR="NOHOME home '$h' dev '$dv'"; fi
  echo "$(ts) drain on gw$h ($dv): $DR" | tee -a "$O/drain.txt"
fi
# par2 (13 Dec, r9 throughput check): the load's start, end (epoch s), MB and its own last line, per run.
echo "load_t0 $LOAD_T0 load_t1 $LOAD_T1 mb $2 secs $(awk -v a="$LOAD_T0" -v b="$LOAD_T1" 'BEGIN{printf "%.1f", b-a}') last ${LOAD_LAST:-}" > "$O/load.txt"
# io sampler: per gateway, its cgroup's io.stat (bytes, ios) and io.pressure (some/full avg10 and total us)
( while [[ ! -f $O/.stop ]]; do
    t=$(date +%s.%N)
    for n in 1 2 3 4; do
      c=$(cg gw$n)
      echo "$t gw$n $(tr '\n' ' ' < $c/io.stat 2>/dev/null) | $(tr '\n' ' ' < $c/io.pressure 2>/dev/null)"
    done
    sleep 0.25
  done > "$O/iosample.txt" ) &
SAMP=$!
# thread sampler: per gateway, bytes written per thread name (sprig-raft-snap-*, rocksdb:*, sprig-raft-purge-*, ...)
( while [[ ! -f $O/.stop ]]; do
    t=$(date +%s.%N)
    for n in 1 2 3 4; do
      p=$(cat "$S/gw$n.pid" 2>/dev/null) || continue
      for d in /proc/$p/task/*; do
        c=$(cat $d/comm 2>/dev/null) || continue
        w=$(awk '/^write_bytes/ {print $2}' $d/io 2>/dev/null)
        [[ -n $w && $w != 0 ]] && echo "$t gw$n ${c// /_} $w"
      done
      echo "$t gw$n RSS_KB $(awk '/VmRSS/{print $2}' /proc/$p/status 2>/dev/null) $(awk '/RssAnon|RssFile/{printf "%s%s ", $1, $2}' /proc/$p/status 2>/dev/null)" >> "$O/rss.txt"
    done
    # every ~5 s: the memory governor's view (budget, block cache, Raft tails) of each gateway
    if (( $(date +%s) % 5 == 0 )); then
      for n in 1 2 3 4; do
        echo "$t gw$n $(curl -s --max-time 1 "http://127.0.0.1:$($ST port $n readyz)/metrics" | grep -E '^sprig_memory_(budget_bytes|class_used_bytes\{class="(block_cache|raft_tail|memtables)"\})' | tr '\n' ' ')" >> "$O/mem.txt"
      done
    fi
    sleep 1
  done > "$O/threadio.txt" ) &
TSAMP=$!
# par2 MS_THR=1: per-thread state / wchan / CPU every 50 ms on every gateway during the move (thr.py, no root).
if [[ ${MS_THR:-0} == 1 ]]; then
  for n in 1 2 3 4; do python3 "$M/thr.py" "$S/gw$n.pid" "$O/thr-gw$n.txt" --stop "$O/.stop" --max-secs 3600 & done
fi
# par2 MS_TRACE=1 (SE2125/SE2126): off-CPU kernel stacks of the sprig-raft-* threads, slow ext4 fsyncs, slow block
# requests and jbd2 commits (offcpu.bt, sudo bpftrace), and the reclaim/writeback counters of the host and each
# gateway cgroup every 100 ms (memsamp.py). Times in both are wall clock (UTC in offcpu.txt), as in gaps.txt.
TRPID=
if [[ ${MS_TRACE:-0} == 1 ]]; then
  echo "CONFIG_HZ $(grep -E '^CONFIG_HZ=' /boot/config-$(uname -r) 2>/dev/null | cut -d= -f2)" > "$O/offcpu.txt"
  for n in 1 2 3 4; do echo "gw$n pid $(cat "$S/gw$n.pid")"; done >> "$O/offcpu.txt"
  sudo TZ=UTC BPFTRACE_MAX_MAP_KEYS=65536 nohup bpftrace "$M/offcpu.bt" $(for n in 1 2 3 4; do cat "$S/gw$n.pid"; done) >> "$O/offcpu.txt" 2>&1 &
  TRPID=$!
  python3 "$M/memsamp.py" "$O/memsamp.txt" $(for n in 1 2 3 4; do cg gw$n; done) --stop "$O/.stop" --max-secs 3600 &
  sleep 3
fi
if [[ -n ${MS_SPLIT_CMD:-} ]]; then
  ( eval "$($ST env nmw nmove-app-1 | sed 's/^/export /')"; bash -c "$MS_SPLIT_CMD" ) 2>&1 | tee "$O/split.out" | tail -30
else
  MT_PROBE_DIR=$( ((VOL)) && echo "$W/mnt/{n}" ) MT_OUT=$O/timeline.json python3 "$M/movetest.py" move --secs-before "${MS_SECS_BEFORE:-10}" 2>&1 | tee "$O/move.out" | grep -v "^  " | tail -8
fi
touch "$O/.stop"; wait $SAMP $TSAMP 2>/dev/null
[[ -n $TRPID ]] && { sudo kill -INT "$TRPID" 2>/dev/null; sleep 2; }   # sudo relays the SIGINT to bpftrace
[[ -n $WTPID ]] && { sudo kill -INT "$WTPID" 2>/dev/null; sleep 2; cp "$S/writeoff.txt" "$O/writeoff.txt" 2>/dev/null; }
sleep 0.3; rm -f "$O/.stop"
if ((VOL && BURST > 0)); then touch "$S/burst.stop"; sleep 0.2; cp "$S/burst.txt" "$O/burst.txt" 2>/dev/null; fi
cp "$S/threadio-early.txt" "$O/threadio-early.txt" 2>/dev/null
for n in 1 2 3 4; do
  l=$S/gw$n.log
  cp "$l" "$O/gw$n.log"
  slow=$(grep "slow driver turn" "$l" | grep -o '"took_ms":[0-9]*' | grep -o '[0-9]*$' | sort -n | tail -1)
  echo "== gw$n: lost $(grep -c "lost the unit" "$l") slow_turns $(grep -c "slow driver turn" "$l") slowest_ms ${slow:-0} slow_syncs $(grep -c "a sync was slow" "$l") slow_applies $(grep -c "slow apply step" "$l") restored $(grep -c "snapshot restored" "$l") built $(grep -c "snapshot built" "$l") sent $(grep -c "snapshot sent" "$l") let_go $(grep -c "was let go" "$l")"
done
for n in 1 2 3 4; do
  pk=$(awk -v g=gw$n '$2 == g && $3 == "RSS_KB" && $4 > m {m = $4} END {print int(m / 1024)}' "$O/rss.txt")
  l=$O/gw$n.log
  echo "== gw$n: rss_peak_mb $pk tcp_dropped $(grep "queue is full" "$l" | grep -o '"dropped":[0-9]*' | grep -o '[0-9]*$' | sort -n | tail -1) late_frame_warn $(grep -c "waited long in its peer" "$l") max_waited_ms $(grep -o '"waited_ms":[0-9]*' "$l" | grep -o '[0-9]*$' | sort -n | tail -1) read_held_warn $(grep -c "waited for snapshot chunks" "$l") window_lines $(grep -c "window_waits" "$l")"
  # RocksDB's own log (stalls, stops, compactions) of each gateway's engine
  for f in $(find "$S/engine-$n/" -name LOG 2>/dev/null); do cp "$f" "$O/rocks-gw$n-$(basename "$(dirname "$f")").LOG"; done
done
python3 "$M/rlog.py" "$O"/rocks-gw*.LOG > "$O/rocks.txt" 2>&1; head -c 3000 "$O/rocks.txt"
# par2 (12 Dec): a volume that fills makes every later number meaningless (snapshot builds fail and retry, 12 Dec r1/r3):
# report each volume's use and every gateway's out-of-space lines, and say INVALID if any.
nospc=0
for n in 1 2 3 4; do
  c=$(grep -c "No space left on device" "$S/gw$n.log" 2>/dev/null); nospc=$((nospc + ${c:-0}))
  echo "== gw$n volume: $(df -BM --output=used,size "$W/mnt/$n" 2>/dev/null | tail -1 | tr -s ' ') used/size; no-space lines ${c:-0}; snapshot builds failed $(grep -c "snapshot build failed" "$S/gw$n.log" 2>/dev/null)"
  ((LOGV)) && echo "== gw$n log volume: $(df -BM --output=used,size "$W/mnt/$((n + 4))" 2>/dev/null | tail -1 | tr -s ' ') used/size"
done
((nospc > 0)) && echo "== INVALID RUN: a volume filled (raise VOL_GB or move less)"
for n in 1 2 3 4; do echo "== gw$n raft log: $(du -sm "$S/engine-$n/raft-repl" 2>/dev/null | cut -f1) MB on disk, $(ls "$S/engine-$n/raft-repl" 2>/dev/null | wc -l) files"; done
# MS_RESTART_TIME: gw2 (a follower holding the unit's full log) restarted inside its cgroup, timed to /readyz.
if [[ -n ${MS_RESTART_TIME:-} ]]; then
  c=$(cg gw2); $ST stop gw2 >/dev/null 2>&1; t0=$(date +%s.%N)
  bash -c "echo \$\$ | sudo tee $c/cgroup.procs >/dev/null; exec $ST start gw2" >/dev/null 2>&1
  for _ in $(seq 1 600); do curl -fsS -o /dev/null "http://127.0.0.1:$($ST port 2 readyz)/readyz" 2>/dev/null && break; sleep 0.1; done
  echo "== gw2 restart to readyz: $(awk -v a=$t0 -v b=$(date +%s.%N) 'BEGIN{printf "%.1f", b-a}') s; RSS $(awk '/VmRSS/{print int($2/1024)}' /proc/$(cat $S/gw2.pid)/status 2>/dev/null) MB"
fi
python3 "$M/gaps.py" "$O/timeline.json" "$O" "${GAP_MS:-40}" > "$O/gaps.txt" 2>&1
head -c "${GAPS_SHOW:-5000}" "$O/gaps.txt"
if [[ -z ${MS_KEEP:-} ]]; then
  $ST purge >/dev/null 2>&1
  for n in gw1 gw2 gw3 gw4; do sudo rmdir "$(cg $n)" 2>/dev/null || true; done
  ((VOL)) && bash "$M/vol.sh" down
fi
echo "$(ts) done"
