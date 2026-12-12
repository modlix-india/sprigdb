#!/usr/bin/env python3
"""burst.py (par2, M10 cloud move-pause): emulates an OCI block volume's burst credits on the harness volumes.

Run as root, one process for all gateways:
    sudo python3 burst.py <cgroup dir>=<MAJ:MIN> ... [--sustained MB] [--burst MB] [--bucket MB] [--iops N]
        [--log FILE] [--stop FILE]

Each gateway's writes on its own volume are capped through cgroup v2 io.max like a token bucket: while the
volume has credits it may write at --burst MB/s; credits drain by what it writes over --sustained and refill by
what it leaves unused under it, up to --bucket MB. Empty, the cap drops to --sustained until a tenth of the
bucket has refilled. Reads stay capped at --sustained (as move.sh did). The harness volumes had a hard cap only
(SE1527: "no burst credits"): there the engine's 100 ms volume probe read ~145 MB/s, on OCI 314-334 MB/s.

Samples io.stat every 20 ms; writes io.max only when the state changes. Logs each change with the credits left.
Ends when --stop exists or after --max-secs (default 2 h), restoring the sustained cap.
"""
import argparse
import os
import sys
import time

MB = 1_000_000


def wbytes(cg: str, dev: str) -> int:
    try:
        with open(os.path.join(cg, "io.stat")) as f:
            for line in f:
                if line.startswith(dev + " "):
                    for kv in line.split()[1:]:
                        k, _, v = kv.partition("=")
                        if k == "wbytes":
                            return int(v)
    except FileNotFoundError:
        pass
    return 0


def set_cap(cg: str, dev: str, wbps: int, rbps: int, iops: int) -> None:
    with open(os.path.join(cg, "io.max"), "w") as f:
        f.write(f"{dev} rbps={rbps} wbps={wbps} riops={iops} wiops={iops}\n")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("vols", nargs="+", help="<cgroup dir>=<MAJ:MIN>")
    ap.add_argument("--sustained", type=float, default=120)
    ap.add_argument("--burst", type=float, default=330)
    ap.add_argument("--bucket", type=float, default=1024)
    ap.add_argument("--iops", type=int, default=15000)
    ap.add_argument("--log", default="/dev/stdout")
    ap.add_argument("--stop", default="")
    ap.add_argument("--prefix", default="m10f", help="the harness name: only /sys/fs/cgroup/<prefix>-gw* are touched")
    ap.add_argument("--max-secs", type=float, default=7200, help="ends by itself after this long")
    a = ap.parse_args()
    sus, bur, cap = int(a.sustained * MB), int(a.burst * MB), a.bucket * MB
    vols = []
    for v in a.vols:
        cg, _, dev = v.partition("=")
        if not os.path.basename(cg).startswith(f"{a.prefix}-gw") or not cg.startswith("/sys/fs/cgroup/"):
            sys.exit(f"burst.py: refusing cgroup {cg} (only /sys/fs/cgroup/{a.prefix}-gw*)")
        vols.append({"cg": cg, "dev": dev, "last": wbytes(cg, dev), "credit": cap, "bursting": True})
        set_cap(cg, dev, bur, sus, a.iops)
    log = open(a.log, "a", buffering=1)
    log.write(f"{time.time():.3f} start sustained {a.sustained} burst {a.burst} bucket {a.bucket} MB, {len(vols)} vols\n")
    t = time.monotonic()
    deadline = t + a.max_secs
    while not (a.stop and os.path.exists(a.stop)) and time.monotonic() < deadline:
        time.sleep(0.02)
        now = time.monotonic()
        dt, t = now - t, now
        for v in vols:
            w = wbytes(v["cg"], v["dev"])
            d, v["last"] = max(0, w - v["last"]), w
            v["credit"] = min(cap, max(0.0, v["credit"] + sus * dt - d))
            if v["bursting"] and v["credit"] <= 0:
                v["bursting"] = False
                set_cap(v["cg"], v["dev"], sus, sus, a.iops)
                log.write(f"{time.time():.3f} {os.path.basename(v['cg'])} credits out: {a.sustained} MB/s\n")
            elif not v["bursting"] and v["credit"] >= cap / 10:
                v["bursting"] = True
                set_cap(v["cg"], v["dev"], bur, sus, a.iops)
                log.write(f"{time.time():.3f} {os.path.basename(v['cg'])} credits back ({v['credit'] / MB:.0f} MB): burst {a.burst} MB/s\n")
    for v in vols:
        set_cap(v["cg"], v["dev"], sus, sus, a.iops)
    log.write(f"{time.time():.3f} stop\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
