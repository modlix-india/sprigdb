#!/usr/bin/env python3
"""netsample.py (par2, M10 3 GB restore stalls): samples this machine's TCP state so a ~215-220 ms writer gap can be
matched to a TCP retransmission timeout (Linux's minimum RTO is 200 ms) or a receive-side drop, or ruled out.

    python3 netsample.py <out.txt> [--ports 7071,7072,...] [--every 0.1] [--ss-every 0.25] [--stop FILE] [--max-secs N]

Every --every s: the counters from /proc/net/snmp (Tcp) and /proc/net/netstat (TcpExt) that changed since the last
sample, as "<epoch> ctr name=+delta ...". Every --ss-every s with --ports: `ss -tinH` for connections to or from
those ports (the Raft listeners): one "<epoch> ss <local> <peer> rto:.. rtt:.. cwnd:.. unacked:.. retrans:..
lost:.. send-q recv-q" line each. Read-only; stops on --stop's file or after --max-secs (default 3600).
"""
import argparse, os, re, subprocess, sys, time

KEEP = {
    "Tcp": {"RetransSegs", "InErrs", "OutRsts", "AttemptFails", "EstabResets"},
    "TcpExt": {"TCPTimeouts", "TCPLossProbes", "TCPLossProbeRecovery", "TCPSlowStartRetrans", "TCPFastRetrans",
               "TCPLostRetransmit", "TCPSpuriousRTOs", "TCPZeroWindowDrop", "TCPRcvQDrop", "TCPBacklogDrop",
               "TCPRcvCollapsed", "TCPRcvPruned", "PruneCalled", "TCPOFOQueue", "TCPOFODrop", "TCPToZeroWindowAdv",
               "TCPFromZeroWindowAdv", "TCPWantZeroWindowAdv", "TCPMemoryPressures", "TCPAbortOnTimeout",
               "TCPDelivered", "DelayedACKs", "TCPSackRecovery"},
}


def counters():
    out = {}
    for path in ("/proc/net/snmp", "/proc/net/netstat"):
        try:
            lines = open(path).read().splitlines()
        except OSError:
            continue
        for head, vals in zip(lines[0::2], lines[1::2]):
            h, v = head.split(), vals.split()
            proto = h[0].rstrip(":")
            if proto not in KEEP:
                continue
            for k, x in zip(h[1:], v[1:]):
                if k in KEEP[proto]:
                    out[f"{proto}.{k}"] = int(x)
    return out


def ss_lines(ports):
    try:
        r = subprocess.run(["ss", "-tinH", "state", "established"], capture_output=True, text=True, timeout=2)
    except (OSError, subprocess.TimeoutExpired):
        return []
    rows, cur = [], None
    for line in r.stdout.splitlines():
        if not line.startswith((" ", "\t")):
            cur = line.split()
            continue
        if cur is None or len(cur) < 4:
            continue
        local, peer = cur[2], cur[3]
        lp, pp = local.rsplit(":", 1)[-1], peer.rsplit(":", 1)[-1]
        if ports and lp not in ports and pp not in ports:
            continue
        info = " ".join(m.group(0) for m in re.finditer(
            r"\b(rto|rtt|cwnd|unacked|retrans|lost|bytes_retrans|backoff|rcv_space|notsent):\S+", line))
        rows.append(f"ss {local} {peer} sendq {cur[1]} recvq {cur[0]} {info}")
        cur = None
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("out")
    ap.add_argument("--ports", default="")
    ap.add_argument("--every", type=float, default=0.1)
    ap.add_argument("--ss-every", type=float, default=0.25)
    ap.add_argument("--stop", default="")
    ap.add_argument("--max-secs", type=float, default=3600)
    a = ap.parse_args()
    ports = {p.strip() for p in a.ports.split(",") if p.strip()}
    end = time.time() + a.max_secs
    last, next_ss = counters(), 0.0
    with open(a.out, "a", buffering=1) as f:
        f.write(f"{time.time():.3f} start ports {sorted(ports)} every {a.every} ss {a.ss_every}\n")
        while time.time() < end and not (a.stop and os.path.exists(a.stop)):
            time.sleep(a.every)
            t = time.time()
            now = counters()
            d = [f"{k}=+{now[k] - last.get(k, 0)}" for k in sorted(now) if now[k] != last.get(k, 0)]
            if d:
                f.write(f"{t:.3f} ctr {' '.join(d)}\n")
            last = now
            if ports and t >= next_ss:
                for row in ss_lines(ports):
                    f.write(f"{t:.3f} {row}\n")
                next_ss = t + a.ss_every
        f.write(f"{time.time():.3f} stop\n")


if __name__ == "__main__":
    sys.exit(main())
