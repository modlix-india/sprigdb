---
title: Failover
audience: [operator]
sidebar:
  order: 7
---

# Failover

On SprigDB's storage engine, failover is Raft's: each tenant's data is one placement unit, replicated to three or more nodes, and the unit's voters elect a new leader when its leader stops. This page explains that, then the DC lease and fencing. Failing a tenant over to another data centre, with standby copies there, is planned for N3.

## Failover on the storage engine

- **A leader that stops.** The unit's other voters elect a new leader, usually within a few seconds. A write commits only once a majority of the voters have it, so a commit that was acknowledged is never lost by a failover.
- **Reads on a leader** are served only while its leader lease holds, so a cut-off old leader can't answer reads with stale data.
- **Sessions** of the tenant on the old leader close at a safe point with 39502 `ER_SPRIG_SESSION_MOVED`; clients reconnect through any node, which hands them to the new leader. Kafka clients follow `NOT_LEADER_OR_FOLLOWER` and Metadata, and a write that reaches a node that no longer leads fails with the retryable 39110.
- **A commit whose outcome is unknown** (the leader stopped between accepting it and answering) closes the connection with 39441 `ER_SPRIG_COMMIT_OUTCOME_UNKNOWN`: check whether the transaction applied before retrying.
- **A node gone for good.** After `replication.dead_node_minutes` (5) the node is marked `dead`, and the leader of each of its units makes a new copy on another node. `sprigctl node remove` does that at once, and `sprigctl node restore` undoes it. See [Clusters](clusters.md#storage-engine-nodes).
- **A planned stop.** `sprigctl node drain` hands the units a node leads to other voters before you stop it, and a node stopped with `SIGTERM` does the same by itself.

A unit with no majority of its voters up takes no writes until enough of them return. Supported shapes are one node (no failover), or three and more.

**Planned for N3:** data-centre failover, standby copies of a tenant in other data centres and the stepped return of a data centre after an outage. The earlier MariaDB-based versions (cluster failover, job standbys, the global DC failover decision, `sprigctl tenant failover|standby`) were removed.

## Leases and fencing

Write authority comes from leases in etcd. A process that can't renew its lease stops writing on its own; nothing has to reach it.

| Lease | Held by | TTL setting | Losing it means |
|---|---|---|---|
| **DC lease** (`dc-leases/<dc>`) | The DC's controllers | `failover.dc_lease_seconds` (10) | The DC stops granting permits. |
| **Permit** (a sub-lease of the DC lease) | Every gateway and worker, renewed every second from the DC's controllers | Granted for up to half the DC lease's TTL | A gateway fails writes for tenants homed in its DC with 39501 `ER_SPRIG_DC_FENCED` (reads continue). A worker stops its jobs' writes. |

Permits end `failover.fence_lead_ms` (3000) **before** etcd could expire the DC lease, measured on the holder's own clock read before it asked, so delays only end a permit earlier. A watchdog thread in every holder fences directly when the process stalls for `failover.watchdog_ms` (1000), and aborts the process if it is still stuck after twice that. A process that was paused (by a debugger, a VM freeze) fences when it resumes.

`failover.self_fence = false` turns self-fencing off for a DC.

## What clients see

| Event | Error | Retry | What to do |
|---|---|---|---|
| The tenant's leader node stopped, or leadership moved | 39502 `ER_SPRIG_SESSION_MOVED` | yes | Reconnect through any node |
| A write reached a node that no longer leads the tenant's data | 39110 `ER_SPRIG_SHARD_MOVED` | yes | Retry |
| The leader stopped during `COMMIT` | 39441 `ER_SPRIG_COMMIT_OUTCOME_UNKNOWN` | no | Check whether the transaction applied, then repeat what is missing |
| The home DC lost its lease | 39501 `ER_SPRIG_DC_FENCED` | yes | Reads continue. Writes resume when the DC renews its lease |

Use a pool that reconnects, and retry transactions.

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

All are operator-only and apply live. The full list, with bounds, is in the [settings reference](../reference/settings.md).

## Related

- [Clusters](clusters.md)
- [Data centres](data-centres.md)
- [Troubleshooting failover](../troubleshooting/failover.md)
- [Monitoring](monitoring.md)
- [Error codes](../reference/errors.md)
