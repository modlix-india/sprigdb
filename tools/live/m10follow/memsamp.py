#!/usr/bin/env python3
"""memsamp.py (par2, 12 Dec; SE2125/SE2126): the host's reclaim and writeback counters and each gateway cgroup's
memory counters, every --every ms, as deltas (counters) or values (gauges). No root needed.

    python3 memsamp.py <out> <cgroup dir>... [--every 100] [--stop FILE] [--max-secs 3600]

Lines:  <unix time> vm <name>=<delta or value> ...            (only names that changed, plus the dirty/writeback gauges)
        <unix time> <cgroup basename> <name>=<delta or value> ...  (memory.stat and memory.events)
"""
import os
import sys
import time

VM_COUNTERS = ("allocstall_normal", "allocstall_movable", "pgscan_direct", "pgsteal_direct", "pgscan_kswapd",
               "pgsteal_kswapd", "compact_stall", "compact_fail", "compact_success", "workingset_refault_file",
               "pgmajfault", "thp_fault_alloc", "pgpgout", "nr_dirtied", "nr_written")
VM_GAUGES = ("nr_dirty", "nr_writeback", "nr_free_pages", "nr_file_pages")
CG_COUNTERS = ("pgscan", "pgsteal", "pgscan_direct", "pgsteal_direct", "workingset_refault_file", "pgmajfault",
               "file_written")
CG_GAUGES = ("anon", "file", "file_dirty", "file_writeback")
EV = ("low", "high", "max", "oom")


def kv(path, sep=" "):
    out = {}
    try:
        with open(path) as f:
            for line in f:
                p = line.split(sep) if sep != " " else line.split()
                if len(p) >= 2:
                    try:
                        out[p[0].strip()] = int(p[1])
                    except ValueError:
                        pass
    except OSError:
        pass
    return out


def main():
    a = sys.argv[1:]
    if not a:
        sys.exit(__doc__)
    out = a[0]
    every, stop, max_secs, cgs = 100, None, 3600.0, []
    i = 1
    while i < len(a):
        if a[i] == "--every":
            every = int(a[i + 1]); i += 2
        elif a[i] == "--stop":
            stop = a[i + 1]; i += 2
        elif a[i] == "--max-secs":
            max_secs = float(a[i + 1]); i += 2
        else:
            cgs.append(a[i]); i += 1
    end = time.time() + max_secs
    last_vm, last_cg = {}, {}
    with open(out, "w") as f:
        f.write(f"{time.time():.3f} start every {every} ms cgroups {' '.join(os.path.basename(c) for c in cgs)}\n")
        while time.time() < end and not (stop and os.path.exists(stop)):
            t = time.time()
            vm = kv("/proc/vmstat")
            parts = []
            for k in VM_COUNTERS:
                if k in vm and k in last_vm and vm[k] != last_vm[k]:
                    parts.append(f"{k}=+{vm[k] - last_vm[k]}")
            parts += [f"{k}={vm[k]}" for k in VM_GAUGES if k in vm]
            f.write(f"{t:.3f} vm {' '.join(parts)}\n")
            last_vm = vm
            for c in cgs:
                st = kv(os.path.join(c, "memory.stat"))
                ev = kv(os.path.join(c, "memory.events"))
                b = os.path.basename(c)
                prev = last_cg.get(c, ({}, {}))
                ps = []
                for k in CG_COUNTERS:
                    if k in st and k in prev[0] and st[k] != prev[0][k]:
                        ps.append(f"{k}=+{st[k] - prev[0][k]}")
                for k in EV:
                    if k in ev and k in prev[1] and ev[k] != prev[1][k]:
                        ps.append(f"ev_{k}=+{ev[k] - prev[1][k]}")
                ps += [f"{k}={st[k]}" for k in CG_GAUGES if k in st]
                f.write(f"{t:.3f} {b} {' '.join(ps)}\n")
                last_cg[c] = (st, ev)
            f.flush()
            time.sleep(max(0.0, every / 1000 - (time.time() - t)))


if __name__ == "__main__":
    main()
