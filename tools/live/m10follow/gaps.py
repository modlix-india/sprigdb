#!/usr/bin/env python3
"""gaps.py <timeline.json> <dir with gw*.log> [min_ms=40]: every gap between acknowledged writes of at least min_ms in
the move window, with the writers' events and the gateways' log lines (all levels) inside it, times relative to the gap's
start (the last ack before it)."""
import json, sys, glob, os, datetime

tl = json.load(open(sys.argv[1]))
d = sys.argv[2]
mn = float(sys.argv[3]) / 1000 if len(sys.argv) > 3 else 0.04
acks = tl["acks"]
t0, t1 = tl["t_move"] - 1, tl["t_done"] + 10
logs = []
for f in sorted(glob.glob(os.path.join(d, "gw*.log"))):
    gw = os.path.basename(f)[:-4]
    for line in open(f, errors="replace"):
        if not line.startswith("{"):
            continue
        try:
            j = json.loads(line)
        except ValueError:
            continue
        ts = j.get("timestamp")
        if not ts:
            continue
        t = datetime.datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()
        if t0 - 1 <= t <= t1 + 1:
            msg = j.get("message", "")
            extra = {k: v for k, v in j.items() if k not in ("timestamp", "level", "message", "target", "log.file",
                                                               "log.line", "log.module_path", "log.target", "span", "spans")}
            logs.append((t, gw, j.get("level", ""), j.get("target", ""), msg, extra))
logs.sort(key=lambda x: x[0])
gaps = []
for a, b in zip(acks, acks[1:]):
    g = b[0] - a[0]
    if g >= mn and t0 <= a[0] <= t1:
        gaps.append((a[0], b[0], g))
print(f"{len(gaps)} gaps >= {mn * 1000:.0f} ms; move {tl['from']} -> {tl['to']}, entry gw{tl['entry']}, "
      f"{tl.get('proto')}")
# The hand-off (the leaving node's log: when it logged, minus how long it took) and the target's restores.
ho = [(L[0] - L[5].get("ms", 0) / 1000, L[0]) for L in logs if "handed the unit's leadership over" in L[4]]
rs = [(L[0] - L[5].get("ms", 0) / 1000, L[0]) for L in logs if "snapshot restored" in L[4]]
allg = [(b[0] - a[0], a[0], b[0]) for a, b in zip(acks, acks[1:]) if t0 <= a[0] <= t1]
for h0, h1 in ho:
    hg = max((g for g in allg if g[1] <= h1 and g[2] >= h0), default=None)
    print(f"HANDOFF at +{h0 - tl['t_move']:.2f} s: transfer {1000 * (h1 - h0):.0f} ms; its gap "
          f"{1000 * hg[0]:.0f} ms" if hg else "HANDOFF: no gap found")
for r0, r1 in rs:
    print(f"RESTORE +{r0 - tl['t_move']:.2f}..+{r1 - tl['t_move']:.2f} s")
out = [g for g in allg if not any(r0 - 25 <= g[1] <= r1 + 5 for r0, r1 in rs)]
print(f"MAX GAP outside the restore windows (transfer..restore+5 s): {1000 * max(out, default=(0,))[0]:.0f} ms; "
      f"overall {1000 * max(allg, default=(0,))[0]:.0f} ms")
disk = [e for e in tl["events"] if e[1] == "disk"]
print(f"DISK fsync probe over 15 ms: {len(disk)}; over 100 ms: "
      f"{sum(1 for e in disk if float(e[2].split()[2]) > 100)}; worst {max((float(e[2].split()[2]) for e in disk), default=0):.0f} ms")
for s, e, g in sorted(gaps, key=lambda x: -x[2])[:int(os.environ.get("TOP", "6"))]:
    print(f"\n=== gap {g * 1000:.0f} ms at +{s - tl['t_move']:.2f} s "
          f"({datetime.datetime.fromtimestamp(s, datetime.timezone.utc).strftime('%H:%M:%S.%f')[:-3]} UTC)")
    rows = []
    for ev in tl["events"]:
        if s - 0.02 <= ev[0] <= e + 0.02 or ("probe" in ev[2] and s - 0.5 <= ev[0] <= e):
            rows.append((ev[0], f"   w{ev[1]} {ev[2]}"))
    for L in logs:
        if s - 0.05 <= L[0] <= e + 0.02:
            ex = json.dumps(L[5])[:220]
            rows.append((L[0], f"   {L[1]} {L[2][:1]} {L[3].split('::')[-1]}: {L[4][:150]} {ex}"))
    firsts = {}
    for a in acks:
        if a[0] >= e - 1e-6 and a[2] not in firsts:
            firsts[a[2]] = a
        if len(firsts) == 4 or a[0] > e + 2:
            break
    for w, a in firsts.items():
        rows.append((a[0], f"   w{w} first ack after (lat {a[1] * 1000:.1f} ms)"))
    for t, r in sorted(rows, key=lambda x: x[0])[:int(os.environ.get("ROWS", "80"))]:
        print(f"{(t - s) * 1000:+8.1f} {r}")
