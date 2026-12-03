---
title: Residency
audience: [operator, dba]
sidebar:
  order: 9
---

# Residency

A residency policy keeps a tenant's data, and its credentials, inside a chosen set of data centres: those in one jurisdiction, one country, or a named list. SprigDB checks the policy at every point where the tenant's data could go to another data centre, so a new tenant's home, a login, a change feed, a sink or inherited data can't take it outside. Use it for customers bound by data-protection or sovereignty rules.

## Data-centre tags

Residency is a condition over **tags** on data centres. Operators tag a data centre when they register it:

```sh
sprigctl dc register dc-fra --tags jurisdiction=EU,country=DE,provider=hetzner
sprigctl dc register dc-ams --tags jurisdiction=EU,country=NL
sprigctl dc register dc-iad --tags jurisdiction=US,country=US
```

Every data centre also has the pseudo-tag `dc`, its id.

## Policies

A policy is a condition over tags:

```text
policy   := or_expr                         (an empty policy allows every data centre)
or_expr  := and_expr { or and_expr }
and_expr := unary { and unary }
unary    := not unary | ( or_expr ) | pred
pred     := name = "value" | name != "value" | name in ("value", ...)
name     := dc | a tag key ([a-z][a-z0-9_]{0,31})
```

- `name = "v"` needs the tag present and equal; `name != "v"` holds when the tag is missing or different; `name in (...)` needs the tag present and listed.
- Keywords (`and`, `or`, `not`, `in`) are lower case. Strings are double-quoted, with `\"` and `\\` escapes.

Examples:

| Policy | Allows |
|---|---|
| `jurisdiction = "EU"` | Every data centre tagged `jurisdiction=EU` |
| `country in ("DE", "NL")` | Germany and the Netherlands |
| `jurisdiction = "EU" and provider != "acme-cloud"` | EU data centres not run by one provider |
| `dc in ("dc-fra", "dc-ams")` | Two named data centres |

A policy that doesn't parse fails with `ER_SPRIG_RESIDENCY_INVALID` (39506).

### Inheritance down the tenant tree

A tenant's allowed data centres are its own policy's set intersected with its parent's:

```text
allowed(T) = resolve(policy(T)) ∩ allowed(parent(T))      (a root uses its own set)
no policy on T or any ancestor → unrestricted
```

A descendant can narrow its ancestors' residency but never widen it. A new child tenant's home must lie in its parent's set (39507).

## Setting a tenant's residency

Operators set residency with `sprigctl`. Without `--apply`, nothing changes: the plan for the tenant and every descendant is printed.

```sh
sprigctl tenant residency acme --policy 'jurisdiction = "EU"'
```

```text
tenant:              acme (42)
policy:              jurisdiction = "EU"
allowed DCs:         dc-ams, dc-fra
deny remote access:  false
state:               compliant
plan for acme (home dc-iad):
  - ...
plan for pune (home dc-fra): nothing to do
dry run: nothing changed (add --apply)
```

Then apply it:

```sh
sprigctl tenant residency acme --policy 'jurisdiction = "EU"' --apply
sprigctl tenant residency acme                                   # show it
sprigctl tenant residency acme --deny-remote-access true --apply
sprigctl tenant residency acme --policy '' --apply               # remove the tenant's own policy
```

Setting a policy:

1. parses it (39506 if invalid);
2. resolves it through the tree; an empty result fails with `ER_SPRIG_RESIDENCY_UNSATISFIABLE` (39507), naming the ancestor that rules out the rest;
3. warns about data centres admitted only because a tag is missing (with `!=`);
4. plans the changes for the tenant and every descendant; with `--apply`, a step that has no way to comply fails with 39507;
5. writes the policy, its allowed set and `deny_remote_access` to the tenant's directory entry, readable by every data centre, and the allowed set to every descendant.

Residency lives in the global directory rather than in tenant settings, so every data centre can read it, even one that holds none of the tenant's data.

## What residency limits

Each path that could put a tenant's data in another data centre checks the allowed set it commits against, so a policy changed at the same moment stops it at its commit point:

| Path | Check |
|---|---|
| A new tenant's home | Only data centres in the set are chosen |
| New child tenants | The child's home must be in the parent's set (39507) |
| Logins | Credentials stay in allowed data centres (below) |
| Change feeds | A feed can't be read in a data centre outside the set (39507) |
| Sinks | A destination must carry tags the policy admits (`ER_SPRIG_SINK_RESIDENCY`, 39214) |
| Inherited data and shares | Copies and fan-in readers outside the set are refused (`ER_SPRIG_INHERIT_RESIDENCY`, 39243; `ER_SPRIG_SHARE_RESIDENCY_CONFLICT`, 39889) |

A missing or malformed allowed set in a tenant's residency allows nothing: the checks fail closed. If the global directory can't be reached, every reader keeps the last set it saw.

### Sinks

A sink's destination host must carry residency tags, either declared on its connection or known from the provider's region in the host name, and they must satisfy the tenant's policy. A destination with no tags is refused when the tenant has a policy: "`<host>` has no residency tags, and the tenant has a residency policy". See [Sinks](../data-models/sinks.md).

### Messages between tenants

With `residency.cross_tenant_messaging_strict = on` (global, operator only), a pinned tenant can't publish into another tenant's streams or queues stored in a data centre its residency doesn't allow (`ER_SPRIG_STREAM_RESIDENCY`, 39949, or 39243). It is `off` by default.

## Converging after a change

A controller in each data centre runs a residency loop for the tenants homed there, every 10 seconds while a tenant isn't compliant, and again whenever the directory or a data centre's record changes:

1. re-resolve the allowed set (data-centre tags may have changed);
2. drop standby records outside the set (left from the earlier MariaDB layout);
3. pause change-feed subscriptions read in data centres outside the set.

A tenant's home doesn't move: when a change puts the home outside the set, the tenant is reported `violated`, with "the home must move to `<dc>`, and DC moves are not available" in `pending`. Moving a home to another data centre is planned for N3; until then, choose the home with the residency in mind when you create the tenant.

`sprigctl tenant residency <tenant>` shows the state:

| State | Meaning |
|---|---|
| `compliant` | Everything is inside the allowed set |
| `converging` | Corrections are under way; `pending` lists them |
| `violated` | Something is outside the set and can't be moved; `pending` says what |

| Metric | Meaning |
|---|---|
| `sprig_controller_residency_tenants{state}` | Tenants by state |
| `sprig_controller_residency_changes_total` | Policy changes applied |
| `sprig_controller_residency_violations_total{point}` | Corrections the residency loop made, by kind: `standby` dropped, `feed` paused |

## Logins from other data centres

Gateways outside a pinned tenant's allowed data centres never load its credentials. When a client of a pinned tenant connects to such a gateway:

- by default, the gateway **hands the login off** to a gateway in the nearest allowed data centre over the internal peer port (7403, mutual TLS). The allowed data centre checks the password with its own login service, lockout counters and audit, and returns only the result. The client must log in over TLS, because the password has to be checked in full there (the fast path isn't available). Each handoff costs one round trip between data centres and is audited as `auth.handoff`;
- with `--deny-remote-access true`, the gateway refuses the login with `ER_SPRIG_REMOTE_ACCESS_DENIED` (39302) instead.

Every protocol's login follows residency. Most hand off; some can't, because the client's proof can only be checked by the gateway the client is talking to:

| Login | Outside an allowed data centre |
|---|---|
| MySQL and MariaDB (password or token), HTTP and gRPC (Basic, API key, session or identity-provider token) | Handed off; 39302 with `--deny-remote-access true` |
| Redis `AUTH`, AMQP `PLAIN` and `AMQPLAIN`, Bolt, Kafka SASL `PLAIN` | Handed off; 39302 with `--deny-remote-access true` |
| MongoDB SCRAM, Kafka SASL `SCRAM-SHA-256` and `SCRAM-SHA-512`, AMQP `EXTERNAL` (client certificate) | Can't be handed off: refused with 39301, whose message names the allowed data centres (or 39302 with `--deny-remote-access true`). Connect to a gateway in an allowed data centre |

An API key or token is checked in the allowed data centre over the handoff, as a password is. Handoffs that can't be relayed are counted in `sprig_auth_handoffs_total` with outcome `not_relayable`. 
A handoff carries whether the client presented a verified certificate, with its subject and issuer, so accounts with `REQUIRE X509`, `REQUIRE SUBJECT` or `REQUIRE ISSUER` are checked in the allowed data centre as on a direct login (see [Client certificates](tls.md#client-certificates)). A gateway of an earlier release hands off no subject or issuer, so `REQUIRE SUBJECT` and `REQUIRE ISSUER` accounts are refused through it until it is upgraded. After a login, statements go to the tenant's clusters in its home data centre as for any tenant.

## Failover

Failing a tenant over to another data centre is planned for N3; it will promote only copies in allowed data centres. Within a data centre, failover is Raft's and keeps the data where it is. See [Failover](../operate/failover.md).

## Settings and errors

| Setting | Type | Default | Scopes | Meaning |
|---|---|---|---|---|
| `residency.cross_tenant_messaging_strict` | text | `off` | global (operator only) | `on`: a pinned tenant's messages into another tenant's streams and queues are refused outside its residency |

| Code | Name | Meaning |
|---|---|---|
| 39302 | `ER_SPRIG_REMOTE_ACCESS_DENIED` | A login at a gateway outside the allowed data centres, with remote access denied |
| 39506 | `ER_SPRIG_RESIDENCY_INVALID` | The policy doesn't parse |
| 39507 | `ER_SPRIG_RESIDENCY_UNSATISFIABLE` | No data centre satisfies the policy and its ancestors', a step can't comply, or a feed is read outside the set |
| 39214 | `ER_SPRIG_SINK_RESIDENCY` | A sink destination outside the policy |
| 39243 | `ER_SPRIG_INHERIT_RESIDENCY` | Inherited data or a message would land outside the set |
| 39889 | `ER_SPRIG_SHARE_RESIDENCY_CONFLICT` | A share conflicts with a residency policy |
| 39949 | `ER_SPRIG_STREAM_RESIDENCY` | A message into another tenant's stream outside the publisher's residency |

## Related

- [Clusters and data centres](../concepts/clusters-and-data-centres.md)
- [Data centres](../operate/data-centres.md)
- [Failover](../operate/failover.md)
- [Tenant administration](tenant-administration.md)
- [Audit](audit.md)
