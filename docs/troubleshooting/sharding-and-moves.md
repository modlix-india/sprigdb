---
title: Shard split and merge problems
audience: [dba, operator]
sidebar:
  order: 4
---

# Shard split and merge problems

This page covers table splits and merges. For units that move between nodes, see [Clusters](../operate/clusters.md#units).

## Splits and merges

An operator starts a split or merge with `sprigctl shard split` or `shard merge`, against the gateway that leads the tenant's unit; see [Shards and table groups](../concepts/shards-and-table-groups.md#splitting-a-table).

```sh
sprigctl --endpoint https://node1.example.com:8443 shard list 42   # jobs and each table's shard map
```

| Symptom | Cause | Fix |
|---|---|---|
| 39471 `ER_SPRIG_SPLIT_NOT_ALLOWED` | The object isn't a table, the table is split already (split one of its shards), or the two shards aren't neighbours of one table | Read the message; pick the right object or shards |
| 39470 `ER_SPRIG_SHARD_BUSY` when starting | Another split or merge holds that shard | Wait for it to end (`shard list`) |
| 39110 `ER_SPRIG_SHARD_MOVED` from the split or merge command | The node at `--endpoint` doesn't lead every source shard | Run it against the tenant's home gateway. With shard leaders spread over nodes, the home first gathers the merge's shards and answers 39110 for a second or two: retry there, and the merge starts |
| Writes fail with 39110 for a moment | They met the cut-over, which retires the old range in one commit | Retry; drivers' retry on SQLSTATE 40001 or a reconnect covers it |
| A split takes long | The copy runs in small slices, paced so the leader keeps answering | Wait; a new leader carries on a job its predecessor started |

`sprig_shard_jobs_total` counts jobs and `sprig_shard_cutover_seconds` times the cut-overs.

## Related

- [Shards and table groups](../concepts/shards-and-table-groups.md)
- [Sharding in SQL](../sql/sharding.md)
- [Clusters](../operate/clusters.md)
- [Reading SprigDB errors](reading-errors.md)
