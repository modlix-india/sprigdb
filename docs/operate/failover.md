---
title: Failover
audience: [operator]
sidebar:
  order: 7
---

# Failover

Failover in SprigDB is Raft's: each tenant's data is one placement unit, replicated to three or more nodes, and the unit's voters elect a new leader when its leader stops. This page explains that, then the DC lease and fencing. Failing a tenant over to another data centre, with standby copies there, is planned for N3.

## Failover of a unit

- **A leader that stops.** The unit's other voters elect a new leader, usually within a few seconds. A write commits only once a majority of the voters have it, so a commit that was acknowledged is never lost by a failover.
- **Reads on a leader** are served only while its leader lease holds, so a cut-off old leader can't answer reads with stale data. See [Lease reads and paused VMs](#lease-reads-and-paused-vms).
- **Sessions** of the tenant on the old leader close at a safe point with 39502 `ER_SPRIG_SESSION_MOVED`; clients reconnect through any node, which hands them to the new leader. Kafka clients follow `NOT_LEADER_OR_FOLLOWER` and Metadata, and a write that reaches a node that no longer leads fails with the retryable 39110.
- **A commit whose outcome is unknown** (the leader stopped between accepting it and answering) closes the connection with 39441 `ER_SPRIG_COMMIT_OUTCOME_UNKNOWN`: check whether the transaction applied before retrying.
- **A node gone for good.** After `replication.dead_node_minutes` (5) the node is marked `dead`, and the leader of each of its units makes a new copy on another node. `sprigctl node remove` does that at once, and `sprigctl node restore` undoes it. See [Clusters](clusters.md#storage-engine-nodes).
- **A planned stop.** `sprigctl node drain` hands the units a node leads to other voters before you stop it, and a node stopped with `SIGTERM` does the same by itself.

A unit with no majority of its voters up takes no writes until enough of them return. Supported shapes are one node (no failover), or three and more.

**Planned for N3:** data-centre failover, standby copies of a tenant in other data centres and the stepped return of a data centre after an outage.

## Leases and fencing

Write authority comes from leases in etcd. A process that can't renew its lease stops writing on its own; nothing has to reach it.

| Lease | Held by | TTL setting | Losing it means |
|---|---|---|---|
| **DC lease** (`dc-leases/<dc>`) | The DC's controllers | `failover.dc_lease_seconds` (10) | The DC stops granting permits. |
| **Permit** (a sub-lease of the DC lease) | Every gateway and worker, renewed every second from the DC's controllers | Granted for up to half the DC lease's TTL | A gateway fails writes for tenants homed in its DC with 39501 `ER_SPRIG_DC_FENCED` (reads continue). A worker stops its jobs' writes. |

Permits end `failover.fence_lead_ms` (3000) **before** etcd could expire the DC lease, measured on the holder's own clock read before it asked, so delays only end a permit earlier. A watchdog thread in every holder fences directly when the process stalls for `failover.watchdog_ms` (1000), and aborts the process if it is still stuck after twice that. A process that was paused (by a debugger, a VM freeze) fences when it resumes.

`failover.self_fence = false` turns self-fencing off for a DC.

## Lease reads and paused VMs

A unit's leader answers reads alone while its leader lease holds: a majority of the unit's voters accepted one of its messages recently (the lease lasts 900 ms, used for 800 ms), and they vote for no other leader for at least an election timeout (1 s). Without a lease, a read first confirms with a majority that the node still leads (ReadIndex, about one network round trip).

The lease runs on the node's monotonic clock. A VM whose host stops and resumes it (a pause, a suspend, a live migration's last step) gets its clock put back by the hypervisor: on KVM no clock inside the guest counts the stop. A leader resumed that way believes a lease that ran out meanwhile, while the other voters may have elected a new leader and taken writes. SprigDB drops every lease of the node when anything shows the clock stood still:

- **A message from another node.** Every message carries its sender's clock, and the first one that reaches the resumed node shows the stop.
- **A message of a newer term** for a unit it leads (an election happened).
- **A second clock that kept counting**: the CPU's cycle counter on x86 (it counts a plain stop and resume on KVM, not a live migration), boot time (a host's own suspend), the wall clock stepped forward (a time resync after the resume).

`sprig_node_lease_drops_total` counts these by cause; a healthy cluster shows none. `sprig_node_counting_clock` says whether the node has a counting clock.

What stays open: a resumed node that hears from no other node and has no counting clock may answer reads from its own copy for up to the rest of its lease, at most 800 ms after it resumes, if a client reaches it first. That covers every arm64 host (their counters don't count the stop) and every live migration. Two settings narrow or close it:

- `replication.lease_ms_uncounted` (0: off): on a node with no counting clock, a lease is used for at most this many milliseconds (try 200 or 300). The window shrinks to that; reads after it confirm leadership with a quorum, and `sprig_node_reads_total{path="read_index"}` shows how often.
- `replication.lease_reads = false`: every read confirms leadership first, at the cost of a round trip per read. Use it on hosts that stop or live-migrate VMs when no window is acceptable.

## What clients see

| Event | Error | Retry | What to do |
|---|---|---|---|
| The tenant's leader node stopped, or leadership moved | 39502 `ER_SPRIG_SESSION_MOVED` | yes | Reconnect through any node |
| A write reached a node that no longer leads the tenant's data | 39110 `ER_SPRIG_SHARD_MOVED` | yes | Retry |
| The leader stopped during `COMMIT` | 39441 `ER_SPRIG_COMMIT_OUTCOME_UNKNOWN` | no | Check whether the transaction applied, then repeat what is missing |
| The home DC lost its lease | 39501 `ER_SPRIG_DC_FENCED` | yes | Reads continue. Writes resume when the DC renews its lease |

Use a pool that reconnects, and retry transactions.

When a tenant's home node restarts, its tenants' leaderships first go to another copy, and about 10 seconds after the home node is back it asks for them again. That planned move closes the MySQL and MariaDB sessions forwarded to the interim leader, so clients reconnect a second time. This is by design: home leaderships spread the tenants' leaders over the nodes.

## Watching failovers

```sh
sprigctl node list                 # engine nodes and their states
sprigctl unit list --leading       # on a gateway: the units it leads
sprigctl dc list                   # DC states and lease epochs
```

The metrics and alerts for leases and fencing are listed in [Monitoring](monitoring.md) and the [metrics reference](../reference/metrics.md).

## Settings

| Setting | Default | Scopes | Meaning |
|---|---|---|---|
| `failover.dc_lease_seconds` | `10` | dc, global | DC lease TTL |
| `failover.fence_lead_ms` | `3000` | dc, global | Permits end this long before the lease could expire |
| `failover.watchdog_ms` | `1000` | dc, global | A stall that triggers a direct fence |
| `failover.self_fence` | `true` | dc, global | `false` turns self-fencing off |
| `replication.lease_reads` | `true` | dc, global | Unit leaders answer reads under their lease; `false`: every read confirms leadership with a majority first |
| `replication.lease_ms_uncounted` | `0` | dc, global | On a node with no counting clock, the longest a lease is used (ms; 0: the whole usable lease) |

All are operator-only and apply live. The full list, with bounds, is in the [settings reference](../reference/settings.md).

## Related

- [Clusters](clusters.md)
- [Data centres](data-centres.md)
- [Troubleshooting failover](../troubleshooting/failover.md)
- [Monitoring](monitoring.md)
- [Error codes](../reference/errors.md)
