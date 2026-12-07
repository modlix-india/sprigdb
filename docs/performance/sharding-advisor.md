---
title: Sharding advisor
audience: [dba, operator]
sidebar:
  order: 4
---

# Sharding advisor

There is no sharding advisor on the storage engine. A tenant's data is one placement unit, and an operator splits a large table with `sprigctl shard split` (see [Shards and table groups](../concepts/shards-and-table-groups.md#splitting-a-table)). Table groups, distribution keys and choosing them automatically aren't available yet. `SPRIG SHOW ADVICE` and `SPRIG PIN` answer 39960 (see [Sharding in SQL](../sql/sharding.md)).

## Related

- [Shards and table groups](../concepts/shards-and-table-groups.md)
- [Query plans](query-plans.md)
- [Sharding in SQL](../sql/sharding.md)
- [Approvals](../concepts/approvals.md)
- [Sharding and moves troubleshooting](../troubleshooting/sharding-and-moves.md)
