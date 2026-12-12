#!/usr/bin/env python3
"""thr.py (par2): samples a process's threads from /proc every --every ms, no root needed.

    python3 thr.py <pidfile> <out> [--every 50] [--stop FILE] [--max-secs 3600]

Per sample, one line per thread that is in D state (uninterruptible: disk or a kernel lock) or that used CPU since the
last sample:  <unix time> <tid> <comm> <state> <utime+ jiffies> <stime+ jiffies> <wchan>
Threads that slept the whole interval are left out, so a ~215 ms node pause shows as the threads that were stuck in D
(and where: wchan) or burning system time across it. The pid is re-read from <pidfile> when the process restarts.
"""
import argparse
import os
import time


def threads(pid):
    out = {}
    try:
        tids = os.listdir(f"/proc/{pid}/task")
    except OSError:
        return out
    for t in tids:
        try:
            with open(f"/proc/{pid}/task/{t}/stat") as f:
                s = f.read()
            comm = s[s.index("(") + 1:s.rindex(")")].replace(" ", "_")
            rest = s[s.rindex(")") + 2:].split()
            state, ut, st = rest[0], int(rest[11]), int(rest[12])
            try:
                with open(f"/proc/{pid}/task/{t}/wchan") as f:
                    wchan = f.read().strip() or "-"
            except OSError:
                wchan = "?"
            out[t] = (comm, state, ut, st, wchan)
        except (OSError, ValueError, IndexError):
            continue
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("pidfile")
    ap.add_argument("out")
    ap.add_argument("--every", type=float, default=50)
    ap.add_argument("--stop", default="")
    ap.add_argument("--max-secs", type=float, default=3600)
    a = ap.parse_args()
    end = time.monotonic() + a.max_secs
    prev, pid = {}, None
    with open(a.out, "w", buffering=1 << 16) as o:
        while time.monotonic() < end and not (a.stop and os.path.exists(a.stop)):
            try:
                p = open(a.pidfile).read().strip()
            except OSError:
                p = None
            if p != pid:
                pid, prev = p, {}
            if pid:
                now = time.time()
                cur = threads(pid)
                for t, (comm, state, ut, st, wchan) in cur.items():
                    pu, ps = prev.get(t, (None, None, ut, st, None))[2:4]
                    du, ds = ut - pu, st - ps
                    if state == "D" or du or ds:
                        o.write(f"{now:.3f} {t} {comm} {state} {du} {ds} {wchan}\n")
                prev = cur
            time.sleep(a.every / 1000)


if __name__ == "__main__":
    main()
