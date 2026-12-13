#!/usr/bin/env bash
# vol.sh up|down|devs (src dir, on the build VM): one "volume" per gateway, like the OCI data VMs' own block volumes.
# Each is an ext4 file system on a loop device backed by a sparse file in /dev/shm (RAM), so the four gateways never
# share a disk queue (SE1143: the build VM's one /build disk inflated every gap). VOL_DELAY_MS (default 1; 0: none)
# puts a dm-delay device over each loop device, so every read and write takes that long as on a network block
# volume (OCI: 4 KiB fsync p50 1.3-2.5 ms, p99 ~8 ms): without it a RAM-backed log syncs far more often, in smaller
# batches, and uses far more of the volume's bandwidth than on the cloud. move.sh then caps each gateway's I/O on its
# own volume with cgroup v2 io.max at the OCI gate volume's numbers (200 GB at 20 VPU/GB: 120 MB/s, 15,000 IOPS;
# VOL_MBPS / VOL_IOPS change them). Engine dirs: $SPRIG_LIVE_STATE/engine-N -> mnt/N/engine.
# Everything lives under /build/<name> and /dev/shm/<name>-vols (deleted by `down`).
set -uo pipefail
N=${M10F_NAME:-m10f}
[[ $N =~ ^[a-z][a-z0-9]{0,15}$ ]] || { echo "bad M10F_NAME $N"; exit 2; }
W=$(dirname "${SPRIG_LIVE_STATE:?}")
SHM=/dev/shm/$N-vols
GB=${VOL_GB:-10}
# VOL_COUNT 8 (move.sh MS_LOGVOL=1): volumes 5-8 hold gateways 1-4's Raft logs (an operator's separate log volume).
CNT=${VOL_COUNT:-4}
[[ $CNT == 4 || $CNT == 8 ]] || { echo "vol.sh: VOL_COUNT must be 4 or 8"; exit 2; }
DELAY=${VOL_DELAY_MS:-1}
# VOL_WBT_US (par2, 12 Dec, SE2125): a second loop device (direct I/O) over the dm-delay device, with mq-deadline
# and block writeback throttling (wbt_lat_usec) as on OCI's volumes (75000); the file system goes on it, and io.max
# stays on the dm device below, so wbt sees the cap's waits as device latency as it does on the cloud. 0: none.
WBT=${VOL_WBT_US:-0}
# Guards (lead, 11 Dec): only <name>-vol-* devices, mounts only under /build/<name>/mnt/, at most 40 GB of RAM
# images in all (96 GB on buildvm2 with VOL_RAM_MAX_GB=96, lead 12 Dec), and 100 GB of memory available before creating them.
[[ $W == "/build/$N" ]] || { echo "vol.sh: refusing: the stack is not under /build/$N ($W)"; exit 1; }
own() { [[ $1 =~ ^/dev/mapper/$N-vol-[0-9]+$ ]] || grep -qx -- "$1" $SHM/vol-*.top 2>/dev/null || { echo "vol.sh: refusing $2 on $1 (not a $N-vol device)"; exit 1; }; }
under() { [[ $1 =~ ^/build/$N/mnt/[0-9]+$ ]] || { echo "vol.sh: refusing mount point $1"; exit 1; }; }
case ${1:-} in
up)
  ((DELAY > 0)) || { echo "vol.sh: VOL_DELAY_MS must be > 0 (the device is then $N-vol-K)"; exit 1; }
  # The cap is 40 GB; the lead allowed 96 GB on build VM 2 only (12 Dec, for 3 GB moves) with VOL_RAM_MAX_GB=96.
  cap=40; [[ ${VOL_RAM_MAX_GB:-40} == 96 && $(hostname) == buildvm2 ]] && cap=96
  ((GB * CNT <= cap)) || { echo "vol.sh: refusing ${GB} GB x $CNT volumes (at most $cap GB of RAM images on $(hostname))"; exit 1; }
  avail=$(awk '/^MemAvailable/ {print int($2 / 1048576)}' /proc/meminfo)
  ((avail >= 100)) || { echo "vol.sh: only ${avail} GB of memory available (need 100): not creating volumes"; exit 1; }
  sudo mkdir -p $SHM && sudo chown "$(id -u):$(id -g)" $SHM
  # dm-delay: the stock module (lead OK 11 Dec), loaded once and left loaded; nothing else is ever loaded.
  if ((DELAY > 0)) && ! grep -q "^dm_delay " /proc/modules; then
    sudo modprobe dm-delay && echo "vol.sh: loaded dm-delay (left loaded)" || { echo "vol.sh: modprobe dm-delay failed"; exit 1; }
  fi
  for n in $(seq 1 "$CNT"); do
    img=$SHM/vol-$n.img mnt=$W/mnt/$n
    mkdir -p "$mnt"
    if mountpoint -q "$mnt"; then continue; fi
    rm -f "$img"; truncate -s ${GB}G "$img"
    dev=$(sudo losetup --find --show "$img") || exit 1
    echo "$dev" > $SHM/vol-$n.loop
    if ((DELAY > 0)); then
      name=$N-vol-$n
      sudo dmsetup create "$name" --table "0 $(sudo blockdev --getsz "$dev") delay $dev 0 $DELAY" || exit 1
      dev=/dev/mapper/$name
    fi
    echo "$dev" > $SHM/vol-$n.dev
    if ((WBT > 0)); then
      top=$(sudo losetup --find --show --direct-io=on "$dev") || exit 1
      echo "$top" > $SHM/vol-$n.top
      echo mq-deadline | sudo tee /sys/block/"$(basename "$top")"/queue/scheduler >/dev/null
      echo "$WBT" | sudo tee /sys/block/"$(basename "$top")"/queue/wbt_lat_usec >/dev/null
      dev=$top
    fi
    own "$dev" mkfs; under "$mnt"
    sudo mkfs.ext4 -q -F -E lazy_itable_init=0,lazy_journal_init=0 "$dev" || exit 1
    sudo mount -o noatime "$dev" "$mnt" || exit 1
    sudo chown "$(id -u):$(id -g)" "$mnt"
    echo "vol $n: $dev $(lsblk -no MAJ:MIN "$dev" | head -1 | tr -d ' ') on $mnt (delay ${DELAY} ms$( ((WBT > 0)) && echo ", wbt $(cat /sys/block/"$(basename "$dev")"/queue/wbt_lat_usec) us, $(cat /sys/block/"$(basename "$dev")"/queue/scheduler)"))"
  done ;;
down)
  for n in 1 2 3 4 5 6 7 8; do
    mnt=$W/mnt/$n
    if mountpoint -q "$mnt"; then
      under "$mnt"; own "$(findmnt -no SOURCE "$mnt")" umount
      sudo umount "$mnt"
    fi
    [[ -f $SHM/vol-$n.top ]] && sudo losetup -d "$(cat $SHM/vol-$n.top)" 2>/dev/null
    # a detached top loop lets go of the dm device a moment later: retry for up to 5 s, then say so
    if [[ -f $SHM/vol-$n.dev && $(cat $SHM/vol-$n.dev) == /dev/mapper/* ]]; then
      dm=$(basename "$(cat $SHM/vol-$n.dev)")
      for _ in $(seq 1 50); do sudo dmsetup remove "$dm" 2>/dev/null && break; sleep 0.1; done
      sudo dmsetup info "$dm" >/dev/null 2>&1 && echo "vol.sh: WARNING $dm still present"
    fi
    [[ -f $SHM/vol-$n.loop ]] && sudo losetup -d "$(cat $SHM/vol-$n.loop)" 2>/dev/null
    rm -f $SHM/vol-$n.dev $SHM/vol-$n.loop $SHM/vol-$n.top $SHM/vol-$n.img
  done
  rmdir $SHM 2>/dev/null; echo "volumes down" ;;
devs)  # devs: "n MAJ:MIN" per volume (the device the file system is on)
  for n in 1 2 3 4 5 6 7 8; do [[ -f $SHM/vol-$n.dev ]] || continue; echo "$n $(lsblk -no MAJ:MIN "$(cat $SHM/vol-$n.dev)" | head -1 | tr -d ' ')"; done ;;
*) echo "vol.sh up|down|devs"; exit 2 ;;
esac
