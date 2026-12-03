---
title: Failover problems
audience: [operator]
sidebar:
  order: 5
---

# Failover problems

This page covers failover problems on SprigDB's storage engine: units with no leader, units short of copies, sessions that keep moving, and fencing errors. Failing a tenant over to another data centre is planned for N3. For how failover works, see [Failover](../operate/failover.md).

## On the storage engine

Each tenant's data is a Raft group of three or more voters. A new leader is elected within seconds of the old one stopping, and writes need a majority of the voters.

### A unit has no leader

**Symptom.** Statements of a tenant hang and then fail, `sprig_node_units_leaderless` is above 0, and `SprigUnitLeaderless` fires.

**Cause.** Elections take one to five seconds. Minutes without a leader mean the unit lost a majority of its voters (two of three), or the nodes can't reach each other.

**Confirm and fix.**

```sh
sprigctl --endpoint https://node1.example.com:8443 unit list   # the units on this node, their voters and Raft state
sprigctl node list                                                 # dead, draining or removed nodes
```

Bring the lost voters back, or fix the network between the nodes (the Raft port, and mutual TLS: a node whose certificate was revoked with `sprigctl ca revoke` is refused by the others).

### A unit is short of copies

**Symptom.** `sprig_node_units_under_replicated` is above 0 and `SprigUnitUnderReplicated` fires.

**Cause.** A voter is on a dead or removed node, and the unit's leader hasn't been able to make a new copy.

**Fix.** The leader replaces the lost copy on an active node in another failure domain by itself (`sprig_node_rereplications_total` counts it). If no node is usable, add a node, or bring the old one back with `sprigctl node restore <id>`.

### Sessions keep moving

**Symptom.** Clients often get 39502 `ER_SPRIG_SESSION_MOVED`, and `sprig_node_sessions_moved_total` keeps rising.

**Cause.** The tenant's leadership moves between nodes: a node that keeps restarting, a balancer moving homes (`sprigctl unit balance` shows pending moves), or a node whose clock is too far off (`sprig_node_clock_offset_seconds`; past 80% of `replication.max_offset_ms` a node leads no units).

**Fix.** Check the node's restarts and NTP. `sprigctl unit home <tenant> <node>` names a preferred leader.

## Fencing errors

Fencing stops a data centre that may have lost its lease from accepting writes. Clients see these errors:

| Error | Meaning | Retry? | What to do |
|---|---|---|---|
| `ER_SPRIG_DC_FENCED` (39501) | The tenant's home data centre holds no valid lease or permit; writes are refused, reads continue | Yes, once the tenant is re-routed | Retry with backoff. If the message says the permit lapsed *while the statement ran*, the outcome is unknown: check before repeating a non-idempotent write |

MongoDB clients see `ER_SPRIG_DC_FENCED` as MongoDB's own `NotWritablePrimary` (10107) with the `RetryableWriteError` label, so drivers with retryable writes retry on their own. (`ER_SPRIG_RECOVERY_FENCED` (39530) and `ER_SPRIG_ADMISSION_BACKOFF` (39531) come only after a data-centre failover, planned for N3.)

### Confirm

| Metric | Shows |
|---|---|
| `sprig_gateway_fenced` | 1 while the gateway refuses writes |
| `sprig_gateway_permit_remaining_seconds` | Time left on the gateway's permit |
| `sprig_gateway_fenced_writes_total` | Writes refused |
| `sprig_gateway_fence_errors_total` by `outcome` | Fencing errors and whether the statement was retried or lost |

### A gateway refuses writes but its nodes are fine

The gateway's permit lapsed: it couldn't renew it from its data centre's controllers. Check that the controllers run and that the gateway reaches their internal address. A gateway that never saw a controller serving permits doesn't enforce them, so this only happens to gateways that had a permit and lost it.

## Split-brain protection

SprigDB prevents two writers with these rules. When you troubleshoot, don't work around them:

- **A write needs a majority.** A unit's leader commits a write only once a majority of its voters have it, so a leader cut off from the majority can't commit.
- **Reads need a leader lease.** A leader serves reads only while its lease holds, so a cut-off old leader can't answer with stale data.
- **Gateways need a permit.** A gateway refuses writes of tenants homed in its data centre without a valid permit from the DC lease, and doesn't acknowledge a write that finished after its permit lapsed.

## Related

- [Failover](../operate/failover.md)
- [Data centres](../operate/data-centres.md)
- [Clusters](../operate/clusters.md)
- [Monitoring](../operate/monitoring.md)
- [Reading SprigDB errors](reading-errors.md)
