# m10follow: a unit move on emulated cloud volumes

Moves a tenant's unit between four local gateways (`tools/live/stack.sh`) while four writers run. Each gateway's
engine sits on a volume of its own, so the writers' longest gap can be read the way it is on the OCI gate VMs.

Linux only, with sudo. Run every script from the repo root.

- **`move.sh <bindir> <MB> <tag>`**: one move.
  - It loads `<MB>` of 256 KB values and moves the unit.
  - It reports the move, the writers' max gap and p99, missing writes, slow turns, and snapshots built and restored.
  - Logs go to `<state dir>/../out/<tag>/`.
  - `MS_DRAIN=1` measures M10 as Kiran's SE2492 (e) has it: after the load, `drain.py` waits until the unit's home has
    drained (its volume <= `DRAIN_MBPS` 5 MB/s for `DRAIN_HOLD` 10 s, no RocksDB flush or compaction in flight, at most
    `DRAIN_MAX` 900 s; SE2541), then the writers start and the move follows `MS_SECS_BEFORE` s later. Trace: `drain.txt`.
- **`vol.sh up|down|devs`**: one ext4 volume per gateway, on a RAM-backed loop device behind dm-delay (`VOL_DELAY_MS`,
  default 1).
  - `move.sh` caps each gateway's I/O on its volume with cgroup v2 `io.max`: `VOL_MBPS` 120, `VOL_IOPS` 15000.
  - `VOL_BURST_MB` / `VOL_BUCKET_MB` add OCI-like burst credits (`burst.py`).
- **`teardown.sh`**: removes the stack, cgroups, dm and loop devices and RAM images, then prints what is left. The
  line should read `left: cgroups [] dm [] shm [] mounts [0]`.
- **Samplers, usable on any Linux host** (the OCI gateway VMs too):
  - `thr.py <pid file> <out>`: thread state, wchan and CPU every 50 ms, no root needed.
  - `netsample.py <out> --ports <p,...>`: TCP retransmits, RTO timeouts, zero windows and receive drops every 100 ms,
    plus `ss -ti` for the given ports every 250 ms.
  - Both stop on `--stop <file>` and after `--max-secs`.
- **Helpers:**
  - `movetest.py`: the load and the timed writers.
  - `gaps.py`: the gaps against the restore windows.
  - `rlog.py`: the RocksDB LOG stall summary.

## Naming and guards

`M10F_NAME` (default `m10f`) names everything the harness makes. The stack must live under `/build/<name>/`, for
example `SPRIG_LIVE_STATE=/build/<name>/live-stack`.

| What | Name |
|---|---|
| Devices | `/dev/mapper/<name>-vol-N` |
| Mounts | only under `/build/<name>/mnt/` |
| Cgroups | `/sys/fs/cgroup/<name>-gwN` |
| RAM images | `/dev/shm/<name>-vols` |

The volumes take at most 40 GB of RAM, and `vol.sh` refuses to create them unless 100 GB of memory is available.
`burst.py` stops on its stop file and after 2 h at the latest.

## Check that it measures the volumes

Every run's `iosample.txt` should show each gateway's writes on its own dm device (`252:N`), not on the VM's main
disk. `move.sh` stops with FATAL if an `engine-N` isn't on its own volume's mount.

Before 11 Dec, `stack.sh up` removed the `engine-N` links, so every engine ran on the build VM's disk. Results from
about 7 Dec to 11 Dec are not volume measurements.
