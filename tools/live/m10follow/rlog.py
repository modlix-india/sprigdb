#!/usr/bin/env python3
"""rlog.py <LOG>...: per RocksDB LOG file (a gateway's engine): write stalls ("Stalling writes" = RocksDB's slowdown
trigger, "Stopping writes" = its stop trigger) with their reasons, flushes and compactions (count, bytes written, the
longest, total seconds), the most L0 files seen in an event's lsm_state, and the largest pending-compaction estimate if
the stats dumps carry one. Times are the LOG's own (local time of the VM)."""
import json, re, sys, collections
for path in sys.argv[1:]:
    stall = collections.Counter(); stop = collections.Counter(); first = last = None
    comp = [0, 0, 0, 0.0]; flush = [0, 0]; l0 = 0; pend = 0; stalls_dump = ""
    for line in open(path, errors="replace"):
        if "Stalling writes" in line or "Stopping writes" in line:
            why = re.sub(r"[0-9.]+", "#", line.split("writes because", 1)[-1].strip())[:90]
            (stall if "Stalling" in line else stop)[why] += 1
            t = line[:26]; first = first or t; last = t
        if "EVENT_LOG_v1" in line:
            try: e = json.loads(line.split("EVENT_LOG_v1", 1)[1])
            except ValueError: continue
            ev = e.get("event")
            if ev == "compaction_finished":
                comp[0] += 1; comp[1] += e.get("total_output_size", 0)
                us = e.get("compaction_time_micros", 0); comp[2] = max(comp[2], us); comp[3] += us / 1e6
            elif ev == "flush_finished": flush[0] += 1
            elif ev == "table_file_creation" and e.get("file_size"): pass
            s = e.get("lsm_state")
            if s: l0 = max(l0, s[0])
        m = re.search(r"Estimated pending compaction bytes: ?(\d+)", line)
        if m: pend = max(pend, int(m.group(1)))
        if line.startswith("Cumulative stall:"): stalls_dump = line.strip()
    name = path.rsplit("/", 1)[-1]
    print(f"{name}: slowdowns {sum(stall.values())} stops {sum(stop.values())} ({first or '-'} .. {last or '-'}); "
          f"compactions {comp[0]} wrote {comp[1] >> 20} MB longest {comp[2] / 1e6:.1f} s total {comp[3]:.1f} s; "
          f"flushes {flush[0]}; max L0 files {l0}; max pending-compaction estimate {pend >> 20} MB; {stalls_dump}")
    for why, n in (stall + stop).most_common(4):
        print(f"   {n} x {why}")
