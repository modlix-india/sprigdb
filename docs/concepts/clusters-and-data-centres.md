---
title: Clusters and data centres
audience: [dba, operator]
sidebar:
  order: 3
---

# Clusters and data centres

A SprigDB node is one `sprigdb gateway` process with its own storage engine on the machine's disk. Nodes of a data centre form one cluster: each tenant's data is copied between them over Raft. A data centre is a site that holds nodes, controllers, workers and a control plane. Read this page to understand how nodes replicate, where each tenant's data lives, and how requests and reads find the right node.

## Nodes

Every node keeps its data in its engine directory (`SPRIGDB_ENGINE_DIR`, default `/var/lib/sprigdb/engine`): a RocksDB keyspace, the commit log, and stream segment files. A node with no Raft settings runs alone, and every tenant's data is on that one machine.

### Replication

A node becomes one replica of several when it starts with both of these variables set:

| Variable | Meaning |
|---|---|
| `SPRIGDB_ENGINE_RAFT_ID` | This node's Raft id, a small number unique in the cluster |
| `SPRIGDB_ENGINE_RAFT_PEERS` | Every member, this node included: `1=10.0.0.11:26171,2=10.0.0.12:26171,3=10.0.0.13:26171` |
| `SPRIGDB_ENGINE_RAFT_LISTEN` | The address the Raft listener binds; default, this node's own entry in the peers |
| `SPRIGDB_ENGINE_FAILURE_DOMAIN` | The node's rack or zone; a unit's voters sit in distinct domains. Unset, the node is a domain of its own |

Each tenant's data is one **placement unit**, and each unit is one Raft group. A write commits once a majority of the unit's voters have it in their logs, and only the unit's **leader** accepts writes. When a leader stops, the other voters elect a new one, usually within a few seconds. Supported shapes are one node, or three and more.

Where each unit lives depends on `SPRIGDB_ENGINE_PLACEMENT`, which every node must set alike:

- `on` (the default): the controller places each tenant's unit on three ready nodes in distinct failure domains, with the fewest units, when it creates the tenant. A node then holds only the units placed on it, and refuses reads and writes of other units with the retryable error 39110.
- `off`: every node holds a copy of every tenant's unit.

A cluster that ran with `off` can turn it on: each node restarts with the new value, and the node leading each existing tenant's unit records where its copies already are. Nothing moves; `sprig_node_units_unplaced` shows the tenants not recorded yet and goes to 0.

Links between nodes use mutual TLS with node identity when `SPRIGDB_ENGINE_RAFT_TLS_DIR` names a directory with the internal CA and the node's certificate; `sprigctl ca` manages that CA. A cluster without Raft TLS must be started with `SPRIGDB_ENGINE_INSECURE_CLUSTER=true`, for development and tests only.

### Node states

```sh
sprigctl node list            # the DC's engine nodes and their states
sprigctl node show 2
sprigctl node drain 2         # hand every unit it leads to other voters; it keeps its copies
sprigctl node undrain 2
sprigctl node remove 2        # its units get new copies on other nodes now
sprigctl node restore 2       # undo a removal or a dead mark
```

A node not seen for `replication.dead_node_minutes` (5) is marked `dead`, and the leader of each of its units makes a new copy on another node. A dead node that comes back finds it no longer holds those units, and drops them.

`sprigctl unit list` shows the units a gateway holds and their Raft state, and `sprigctl unit move` moves one copy of a tenant's unit to another node. See [Clusters](../operate/clusters.md).

## Data centres

A **data centre** (DC) is a site: a region, a zone or a building. Each has an id such as `mum1`, `fra1` or `iad1`, and holds:

- its nodes (gateways), controllers and workers;
- its own etcd tier of the control plane.

Register a DC:

```sh
sprigctl dc register fra1 --tags country=de,jurisdiction=eu
sprigctl dc list
sprigctl dc show fra1        # the DC and its current leader controller
sprigctl dc latency          # measured p50, p90 and p99 latency between DCs
```

A new DC starts as `joining`; the global leader makes it `active`. `sprigctl dc drain fra1` stops new tenants from being placed there, and `sprigctl dc undrain` reverses a drain.

Tags such as `country` and `jurisdiction` are what [data residency](../security/residency.md) rules match.

### The home DC

Every tenant has a **home DC**: the DC whose control plane holds its directory entry and the descriptor of its unit. A tenant is created in the DC of the controller that `sprigctl` talks to (`--dc` chooses another).

A tenant's data stays in its home DC. Moving a tenant to another DC, and standby copies in other DCs, aren't available yet.

### Nodes in several DCs (experimental)

`SPRIGDB_ENGINE_MULTI_DC=true` (off by default) prepares nodes for data centres that share Raft groups. It changes three things:

- Raft ids must be unique across the whole installation, not only within a DC. A node claims its `SPRIGDB_ENGINE_RAFT_ID` in the global etcd tier when it starts, and a node whose id another node holds doesn't start: 39998 names both nodes and their DCs. Keep each node's `[node] id` and Raft id stable across restarts.
- Each node publishes a short record of itself in the global tier, from which nodes in other DCs learn its Raft address.
- The clock probe measures every DC's nodes; `sprig_node_clock_offset_dc_seconds` shows the offset per pair of DCs, and the `SprigClockOffsetHighAcrossDcs` alert names the pair.

Standby copies and failover between DCs come later; with the switch on, a tenant's data still stays in its home DC.

### Naming the client's DC

A gateway learns which DC a client is in from a hint:

| Protocol | Hint |
|---|---|
| MySQL and MariaDB | The connection attribute `sprig_dc`, or `SET @sprig_dc = 'fra1'` |
| REST | The header `Sprig-DC: fra1` |
| gRPC | The metadata `sprig-dc` |
| MongoDB | An `appName` ending in `~<dc>`, such as `orders~fra1` |
| Redis | A client name ending in `~<dc>`: `CLIENT SETNAME orders~fra1`, or `HELLO ... SETNAME orders~fra1` |

Each statement or command of a session with a known hint counts as a read or a write from that DC, in the traffic counts each gateway sends to the tenant's home DC. `SET @sprig_dc` to a DC that isn't registered answers OK with warning 39503 `ER_SPRIG_UNKNOWN_DC`, and the hint is ignored; on MongoDB and Redis an unknown DC is ignored silently. `sprig_gateway_dc_hints_total` counts hints by `protocol` and `result` (`known`, `unknown` or `missing`). Hints only feed the traffic counts: they never choose which copy serves a read, and never grant access.

## The control plane

SprigDB keeps its control state in etcd, split into two tiers:

| Tier | Keys | Holds |
|---|---|---|
| Global | `/sprig/g/` | The DC registry, the tenant directory (names, ids, state, home DC, the tree), id counters, global-scope settings |
| One per DC | `/sprig/dc/<dc>/` | The DC's node records and the unit descriptors of the tenants homed there (which nodes hold each unit, and its home node), leader elections, leases, gateway, controller and worker registrations, jobs, DC-scope settings |

Each DC runs its own etcd for its tier, so a DC keeps working on its own tenants when it loses contact with the others. The global tier is small and changes rarely: tenant creation, DC changes and global settings. A deployment with one DC can serve both tiers from one etcd.

Each DC elects one **leader controller**, which runs that DC's tenant creation and placement, node health, balancing and job scheduling. Tenants' data doesn't pass through etcd: Raft carries it between nodes.

## How a gateway routes requests

Any gateway accepts any connection. Until it has read the client's login message, it serves the connection itself. The login names the tenant; if another node leads the tenant's unit, the gateway hands the connection to that node over the peer listener, and only copies bytes from then on. A node that knows a newer leader redirects, at most three times.

So a tenant's sessions all run on one node: `KILL`, `SHOW PROCESSLIST`, locks, temporary tables and prepared statements behave as on one server. When the leader moves, the tenant's sessions on the old leader close at a safe point with 39502 `ER_SPRIG_SESSION_MOVED`, and clients reconnect through any node.

Kafka clients follow `NOT_LEADER_OR_FOLLOWER` and Metadata instead, MongoDB clients see one `mongos`, and Bolt drivers get a routing table that names the leader.

## Reads

Reads go to the leader of the tenant's unit unless the client asks to read from a copy. A client can ask with a connection attribute, a database name ending in `@replica`, a session variable or a hint, and a tenant can make copies its default with `reads.read_from`. A copy then serves reads either exactly (as fresh as the leader) or within a bound of staleness, never older than the session's own writes. See [Read routing](../performance/read-routing.md).

## Not supported yet

- Moving a tenant to another data centre, standby data centres and data-centre failover.
- Splitting a tenant across nodes, except a table an operator splits into shards. See [Shards and table groups](shards-and-table-groups.md).

## Related

- [How SprigDB works](overview.md)
- [Clusters](../operate/clusters.md)
- [Data centres](../operate/data-centres.md)
- [Failover](../operate/failover.md)
- [Read routing](../performance/read-routing.md)
