#!/usr/bin/env python3
"""drain.py --dev <name|MAJ:MIN> --logs <engine dir> [--mbps 5] [--hold 10] [--max 900] [--out FILE]

Waits until a node's data volume has drained after a bulk load (M10's method, SE2492 (e)): the device's write rate
(from /proc/diskstats, sectors written x 512) at or below --mbps MB/s in each of --hold consecutive 1 s windows, with
no RocksDB flush or compaction in flight at any poll of those windows (EVENT_LOG_v1 *_started minus *_finished, over
every file named LOG under --logs). Gives up after --max s. One line per second to --out; the last line says
DRAINED or UNDRAINED with the wait. Exit 0 when drained, 1 when not. No root needed."""
import argparse, os, re, sys, time

ap = argparse.ArgumentParser()
ap.add_argument("--dev", required=True)
ap.add_argument("--logs", required=True)
ap.add_argument("--mbps", type=float, default=5.0)
ap.add_argument("--hold", type=int, default=10)
ap.add_argument("--max", type=int, default=900)
ap.add_argument("--out", default="-")
a = ap.parse_args()
out = sys.stdout if a.out == "-" else open(a.out, "a", buffering=1)


def written():
    for line in open("/proc/diskstats"):
        f = line.split()
        if a.dev in (f[2], f"{f[0]}:{f[1]}"):
            return int(f[9]) * 512
    raise SystemExit(f"drain.py: no device {a.dev} in /proc/diskstats")


EV = re.compile(rb'"event": "(compaction|flush)_(started|finished)"')
seen = {}  # LOG path -> (bytes read, in-flight count)


def inflight():
    n = 0
    for root, _, files in os.walk(a.logs):
        for f in files:
            if f != "LOG":
                continue
            p = os.path.join(root, f)
            pos, cnt = seen.get(p, (0, 0))
            try:
                if os.path.getsize(p) < pos:
                    pos, cnt = 0, 0  # a new LOG (RocksDB rolled it): count again from its start
                with open(p, "rb") as fh:
                    fh.seek(pos)
                    data = fh.read()
            except OSError:
                continue
            cut = data.rfind(b"\n") + 1  # only whole lines
            for m in EV.finditer(data[:cut]):
                cnt += 1 if m.group(2) == b"started" else -1
            seen[p] = (pos + cut, cnt)
            n += cnt
    return n


t0 = time.time()
prev = written()
jobs = inflight()
ok = 0
print(f"{time.strftime('%FT%TZ', time.gmtime())} drain dev {a.dev} logs {a.logs}: <= {a.mbps} MB/s for {a.hold} s, "
      f"no flush/compaction in flight, max {a.max} s; jobs now {jobs}", file=out)
while True:
    time.sleep(1.0)
    cur = written()
    mb = (cur - prev) / 1e6
    prev = cur
    jobs = inflight()
    ok = ok + 1 if (mb <= a.mbps and jobs <= 0) else 0
    el = time.time() - t0
    print(f"{time.time():.3f} +{el:6.1f}s w_mb {mb:7.2f} jobs {jobs} quiet {ok}", file=out)
    if ok >= a.hold:
        print(f"DRAINED after {el:.1f} s (quiet {a.hold} s at <= {a.mbps} MB/s, 0 jobs)", file=out)
        print(f"DRAINED {el:.1f}")
        sys.exit(0)
    if el >= a.max:
        print(f"UNDRAINED after {el:.1f} s (last w {mb:.2f} MB/s, jobs {jobs})", file=out)
        print(f"UNDRAINED {el:.1f}")
        sys.exit(1)
