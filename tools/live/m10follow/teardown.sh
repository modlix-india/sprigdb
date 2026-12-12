#!/usr/bin/env bash
# teardown.sh (run from the repo root): removes everything move.sh made on the VM for M10F_NAME (default m10f): its
# stack, the <name>-gw* cgroups (caps reset first), the <name>-vol-* dm devices, their loop devices and
# /dev/shm/<name>-vols. Prints what is left (should be nothing).
set -u
M=$(cd "$(dirname "$0")" && pwd)
N=${M10F_NAME:-m10f}
[[ $N =~ ^[a-z][a-z0-9]{0,15}$ ]] || { echo "bad M10F_NAME $N"; exit 2; }
export M10F_NAME=$N SPRIG_LIVE_STATE=${SPRIG_LIVE_STATE:-/build/$N/live-stack}
W=$(dirname "$SPRIG_LIVE_STATE")
[[ -x $W/stack.sh ]] && "$W/stack.sh" purge >/dev/null 2>&1
touch "$SPRIG_LIVE_STATE/burst.stop" 2>/dev/null; sleep 0.3
bash "$M/vol.sh" down
for c in /sys/fs/cgroup/$N-gw*; do
  [[ -d $c ]] || continue
  # reset the caps first (io.max per device line; cpu.max), then remove the cgroup
  while read -r dev _; do [[ -n $dev ]] && echo "$dev rbps=max wbps=max riops=max wiops=max" | sudo tee "$c/io.max" >/dev/null; done < "$c/io.max"
  echo max | sudo tee "$c/cpu.max" >/dev/null
  sudo rmdir "$c" || echo "could not remove $c (processes left: $(cat $c/cgroup.procs | tr '\n' ' '))"
done
note=""; grep -q "^dm_delay " /proc/modules && note="; dm_delay left loaded, unused"
echo "left: cgroups [$(ls -d /sys/fs/cgroup/$N-* 2>/dev/null | tr '\n' ' ')] dm [$(sudo dmsetup ls 2>/dev/null | grep "^$N-" | tr '\n' ' ')] shm [$(ls -d /dev/shm/$N-* 2>/dev/null)] mounts [$(grep -c "/build/$N/mnt" /proc/mounts)]$note"
