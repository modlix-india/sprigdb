---
title: Data centres
audience: [operator]
sidebar:
  order: 6
---

# Data centres

A data centre (DC) is a site with its own storage-engine nodes (gateways), controllers, workers and etcd. Every tenant has one **home DC**, where its data is written. SprigDB measures the latency between DCs and places new tenants in a DC their residency allows.

A tenant's data stays in its home DC. Moving a tenant's home to another DC, standby copies in other DCs and failing a tenant over to another DC are **planned for N3**, the engine's cross-DC release; the earlier MariaDB-based versions of them were removed.

This page covers the two etcd tiers, registering and draining DCs, tenant homes and latency.

## The two control-plane tiers

| Tier | Holds | Where it runs |
|---|---|---|
| **DC tier**, one etcd per DC | That DC's node records and unit descriptors, leases, jobs and DC-scope settings | Three or five members inside the DC |
| **Global tier**, one etcd for the deployment | The tenant directory (each tenant's home), DC records, global settings, operators, the latency matrix | One voting member in each of three or more sites |

A process finds both through `[meta] dc_seeds` and `[meta] global_seeds` in `sprigdb.toml` (see [Configuration](configuration.md)). Inside a DC, everything keeps working while the global tier is unreachable, except what changes the directory, such as creating tenants.

**Single-etcd mode.** With `global_seeds` empty (or equal to `dc_seeds`), one etcd serves both tiers. Use it for one DC and for development.

Each DC has one **DC leader**, a controller elected through its DC tier, which runs that DC's loops: tenant creation and placement, node health, unit balancing, jobs. The deployment has one **global leader**, elected through the global tier among controllers with `[controller] global_candidate = true`, which activates DCs.

etcd access can be restricted per role with `deploy/etcd/roles.sh`, which creates one etcd user per SprigDB role, named after the role's certificate common name and limited to its key prefixes:

```sh
deploy/etcd/roles.sh dc fra1                  # a DC tier's etcd
deploy/etcd/roles.sh global fra1 ams1 mum1    # the global tier's etcd, every DC named
```

Run it as etcd's root user before `etcdctl auth enable`.

## The first DC

The first DC's controllers start with `[controller] bootstrap = true`. The first one to reach an empty global tier writes the deployment id (`system.deployment_id`, which must match `[meta] deployment_id`), the DC's record as `active`, and the tenant id counter. Later starts only verify the id.

```toml
[node]
dc = "fra1"

[meta]
dc_seeds = ["https://etcd-fra1-0:2379", "https://etcd-fra1-1:2379", "https://etcd-fra1-2:2379"]
global_seeds = ["https://etcd-g-fra1:2379", "https://etcd-g-ams1:2379", "https://etcd-g-mum1:2379"]
deployment_id = "prod-eu"

[controller]
bootstrap = true
global_candidate = true
```

## Add a DC

1. Register it. Registration writes the DC's record as `joining`:

   ```sh
   sprigctl dc register ams1 --tags country=NL,jurisdiction=EU --global-voter
   ```

   | Flag | Meaning |
   |---|---|
   | `--tags key=value` | Tags, comma-separated or repeated. Residency policies match them (`jurisdiction`, `country`). |
   | `--kind full` or `witness` | `full` (the default) runs tenants. A `witness` runs no tenants: it holds a global etcd voter, so two DCs can have a third site. |
   | `--global-voter` | A global etcd voter runs in this DC. |

2. Start the new DC's etcd, and its controllers with `bootstrap = false`, `[node] dc = "ams1"`, its own `dc_seeds` and the shared `global_seeds`. Then start its workers and gateways (its storage-engine nodes).

The global leader marks the DC `active` once its controllers hold the DC lease and latency has been measured both ways between it and every other active DC. Check with:

```sh
sprigctl dc list
```

```text
DC    KIND     STATE    EPOCH  VOTER  TAGS
dc-a  full     active   0      yes    -
ams1  witness  joining  0      no     country=NL,jurisdiction=EU
```

```sh
sprigctl dc show dc-a
```

```text
dc:            dc-a
kind:          full
state:         active
dc_epoch:      0
global_voter:  true
tags:          -
leader:        ctl-a (token 12, build 0.0.1)
```

`dc_epoch` rises each time the DC takes a new DC lease. `leader` names the current DC leader.

## DC states

| State | Meaning |
|---|---|
| `joining` | Registered; waiting for its lease and latency rows |
| `active` | Serving tenants |
| `draining` | Takes no new tenants; still serves the ones homed there |
| `retired` | Empty and out of service |

The states `suspect`, `failed` and `returning` belonged to DC failover, which is planned for N3; no DC enters them now. Only `active`, `joining` and `draining` DCs grant write permits to their gateways and workers. See [Failover](failover.md).

## Drain a DC

```sh
sprigctl dc drain ams1        # no new tenants
sprigctl tenant list          # find the tenants homed there
sprigctl dc undrain ams1      # changed your mind: active again
```

A draining DC keeps serving its tenants, and automatic placement no longer chooses it. The global leader retires a DC once no tenant is homed in it. Moving the remaining tenants out of a DC is planned for N3.

## Tenant homes

When you create a tenant, SprigDB homes it in the **least busy DC** its residency allows. Each DC's leader publishes the DC's spare capacity, and the score is

```text
score(dc) = 0.4 × storage_spare + 0.4 × cpu_spare + 0.2 × connections_spare
```

with the weights from `placement.least_busy_weights`; ties go to the lower DC id. A DC with an active storage-engine node can take tenants. Only DCs that have been `active` for `recovery.stability_minutes` (60) count, unless none has, as in a new deployment. When no DC has published its load yet, the tenant is homed in the DC of the controller you called if its residency allows that DC, and creation fails with 39525 `ER_SPRIG_NO_DC_CAPACITY` if not. Spare capacity from the engine nodes' own load isn't measured yet, so every engine DC scores the same today.

A child tenant's residency lies within its parent's, so its home must be one of the parent's allowed DCs. See [Residency](../security/residency.md).

A tenant's home doesn't change after it is created. Moving a home to another DC (by hand, towards its clients' traffic, or out of a DC its residency no longer allows) is planned for N3. Gateways still count each tenant's reads and writes per client DC and send them to the home DC every `routing.traffic_report_seconds` (10); the controller accepts and drops them for now.

## Latency

Every DC leader pings a controller of every other DC every `control.latency_probe_seconds` (5), keeps p50, p90 and p99 over five minutes, and publishes a row when p50 moves by more than `control.latency_publish_change_pct` (10%), reachability changes, or ten minutes pass. Rows older than 30 minutes are ignored.

```sh
sprigctl dc latency
```

```text
FROM  TO    P50       P90       P99       REACHABLE
fra1  ams1  8.10 ms   9.40 ms   12.30 ms  true
fra1  mum1  61.20 ms  63.00 ms  70.10 ms  true
```

`sprigctl dc latency` shows the matrix; the cross-DC features planned for N3 will place by it.

## Related

- [Clusters and data centres](../concepts/clusters-and-data-centres.md)
- [Failover](failover.md)
- [Residency](../security/residency.md)
- [Backups and moves](backups-and-moves.md)
