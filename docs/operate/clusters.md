---
title: Clusters
audience: [operator]
sidebar:
  order: 5
---

# Clusters

SprigDB's data lives in its storage-engine nodes: each `sprigdb gateway` with its engine directory on local disk, replicating each tenant's data over Raft when there are three or more. This page covers managing those nodes, their units, rolling upgrades and the certificates between nodes.

## Storage-engine nodes

Each node registers itself with its data centre's controller when it starts. `sprigctl node` manages them through the controller's Admin API:

```sh
sprigctl node list                 # the DC's engine nodes and their states
sprigctl node show 2
sprigctl node drain 2 --deadline 60    # hand every unit it leads to other voters; it keeps its copies
sprigctl node undrain 2
sprigctl node remove 2             # its units get new copies on other nodes now
sprigctl node restore 2            # undo a removal or a dead mark
```

A node is `active`, `draining`, `dead` or removed. One not seen for `replication.dead_node_minutes` (5) becomes `dead`, and the leader of each of its units makes a new copy on another node; when it comes back it drops the units it no longer holds.

### Units

```sh
sprigctl --endpoint https://node1.example.com:8443 unit list --leading   # units this gateway holds, with their Raft state
sprigctl unit move acme --from 2 --to 4 --reason "rack a full"            # move one copy of the tenant's unit
sprigctl unit home acme 3          # make voter 3 the unit's home (preferred leader)
sprigctl unit balance              # units and homes per node, pending moves, the balancer's next pass
sprigctl unit read-copies acme 2   # extra read-only copies of the tenant's unit
```

`unit list` asks the gateway named by `--endpoint`; the others ask the controller. A move off the leader adds the new node as an extra voter and hands it the leadership in one transfer. With `balancer.mode = auto`, the controller's balancer evens out units and homes per node by itself.

A move that is stuck can't be cancelled by a command; `sprigctl unit balance` lists the pending ones. The unit's leader gives a move up by itself, removes the half-made copy and leaves the unit where it was: after 4 hours, or at once when a node of the unit is lost (`dead`, or taken out with `sprigctl node remove`), since a new copy of the lost one comes first. A copy that runs past 10 minutes is tried again, and the new node keeps what it already received. The node a move gave up on isn't chosen for that unit again for 10 minutes.

### Rolling upgrades

```sh
sprigctl node rollout --to 0.9.1     --restart-cmd 'ssh {gateway} sudo systemctl restart sprigdb-gateway'     --rollback-cmd 'ssh {gateway} sudo /opt/sprigdb/rollback.sh' --finalize
sprigctl node version              # the cluster version and each node's
sprigctl node finalize 0.9.1       # raise the cluster version once every node runs it
```

`rollout` takes each node in turn: it drains the node, runs the restart command (`{id}`, `{gateway}` and `{version}` are replaced), waits for the node's health gate (ready, the target version, its copies caught up) and undrains it. A failed gate runs the rollback command and stops. `--nodes` gives the order, `--health-timeout` and `--drain-timeout` (90 s) the limits. See [Upgrades](upgrades.md).

### Certificates between nodes

`sprigctl ca` manages the internal CA for the links between nodes: `init` makes the root and this data centre's issuing CA, `show` lists every node's certificate, and `renew`, `revoke` and `readmit` act on one node. `ca dev-certs` writes a development CA and node certificates offline. See [Deploy on VMs](deploy-vms.md#storage-engine-nodes).

## Related

- [Clusters and data centres](../concepts/clusters-and-data-centres.md)
- [Failover](failover.md)
- [Data centres](data-centres.md)
- [Backups and moves](backups-and-moves.md)
- [sprigctl](../tools/sprigctl.md)
