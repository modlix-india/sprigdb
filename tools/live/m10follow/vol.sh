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
DELAY=${VOL_DELAY_MS:-1}
# Guards (lead, 11 Dec): only <name>-vol-* devices, mounts only under /build/<name>/mnt/, at most 40 GB of RAM
# images in all, and 100 GB of memory available before creating them.
[[ $W == "/build/$N" ]] || { echo "vol.sh: refusing: the stack is not under /build/$N ($W)"; exit 1; }
own() { [[ $1 =~ ^/dev/mapper/$N-vol-[0-9]+$ ]] || { echo "vol.sh: refusing $2 on $1 (not a $N-vol device)"; exit 1; }; }
under() { [[ $1 =~ ^/build/$N/mnt/[0-9]+$ ]] || { echo "vol.sh: refusing mount point $1"; exit 1; }; }
case ${1:-} in
up)
  ((DELAY > 0)) || { echo "vol.sh: VOL_DELAY_MS must be > 0 (the device is then $N-vol-K)"; exit 1; }
  ((GB * 4 <= 40)) || { echo "vol.sh: refusing ${GB} GB x 4 volumes (at most 40 GB of RAM images)"; exit 1; }
  avail=$(awk '/^MemAvailable/ {print int($2 / 1048576)}' /proc/meminfo)
  ((avail >= 100)) || { echo "vol.sh: only ${avail} GB of memory available (need 100): not creating volumes"; exit 1; }
  sudo mkdir -p $SHM && sudo chown "$(id -u):$(id -g)" $SHM
  # dm-delay: the stock module (lead OK 11 Dec), loaded once and left loaded; nothing else is ever loaded.
  if ((DELAY > 0)) && ! grep -q "^dm_delay " /proc/modules; then
    sudo modprobe dm-delay && echo "vol.sh: loaded dm-delay (left loaded)" || { echo "vol.sh: modprobe dm-delay failed"; exit 1; }
  fi
  for n in 1 2 3 4; do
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
    own "$dev" mkfs; under "$mnt"
    sudo mkfs.ext4 -q -F -E lazy_itable_init=0,lazy_journal_init=0 "$dev" || exit 1
    sudo mount -o noatime "$dev" "$mnt" || exit 1
    sudo chown "$(id -u):$(id -g)" "$mnt"
    echo "vol $n: $dev $(lsblk -no MAJ:MIN "$dev" | head -1 | tr -d ' ') on $mnt (delay ${DELAY} ms)"
  done ;;
down)
  for n in 1 2 3 4; do
    mnt=$W/mnt/$n
    if mountpoint -q "$mnt"; then
      under "$mnt"; own "$(findmnt -no SOURCE "$mnt")" umount
      sudo umount "$mnt"
    fi
    if [[ -f $SHM/vol-$n.dev && $(cat $SHM/vol-$n.dev) == /dev/mapper/* ]]; then
      sudo dmsetup remove "$(basename "$(cat $SHM/vol-$n.dev)")" 2>/dev/null
    fi
    [[ -f $SHM/vol-$n.loop ]] && sudo losetup -d "$(cat $SHM/vol-$n.loop)" 2>/dev/null
    rm -f $SHM/vol-$n.dev $SHM/vol-$n.loop $SHM/vol-$n.img
  done
  rmdir $SHM 2>/dev/null; echo "volumes down" ;;
devs)  # devs: "n MAJ:MIN" per volume (the device the file system is on)
  for n in 1 2 3 4; do echo "$n $(lsblk -no MAJ:MIN "$(cat $SHM/vol-$n.dev)" | head -1 | tr -d ' ')"; done ;;
*) echo "vol.sh up|down|devs"; exit 2 ;;
esac
