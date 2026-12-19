---
title: Backups and moves
audience: [operator]
sidebar:
  order: 8
---

# Backups and moves

This page covers backing up a tenant and restoring it to a moment, copying a tenant out and back in with `sprigctl tenant export` and `import`, and backing up etcd and the secrets.

| You want to | Use |
|---|---|
| A backup of a tenant, and restore to any moment of the last `backup.pitr_days` | `sprigctl tenant backup`, `backups` and `restore` |
| A portable copy of one tenant, or to clone it into another | `sprigctl tenant export` and `import` |
| Move one copy of a tenant's data to another node | `sprigctl unit move` ([Clusters](clusters.md#units)) |
| Recover the control plane | An etcd snapshot |

## Back up a tenant

Each node backs up the tenants whose units it leads:

- a **daily backup** of each tenant, after `backup.daily_hour` (02:00 UTC), at one point of the tenant's commit log, cut into content-named chunks: chunks that didn't change since the last backup are referenced, not copied;
- a **continuous archive** of every tenant's commit log, in closed segments.

Everything is sealed with the tenant's key, and the backups read the engine at most `backup.rate_mb_per_sec` (32 MiB/s), so live commits keep their latency.

```sh
sprigctl --endpoint https://node1.example.com:8443 tenant backup acme      # a backup now
sprigctl --endpoint https://node1.example.com:8443 tenant backups acme     # the tenant's backups
sprigctl --endpoint https://node1.example.com:8443 tenant restore acme --to 2026-11-23T10:15:00Z --as acme-restored
sprigctl --endpoint https://node1.example.com:8443 tenant backup-check acme --to -2h
```

These commands go to a gateway whose engine holds the tenant (`--endpoint`), which passes tenant lookups and creation on to the controller. A restore runs on the node that leads the target tenant; the gateway forwards it there.

- `restore` creates a new tenant (`--as`, default `<tenant>-restored`) and restores into it the tenant as it stood at `--to`: the newest backup at or before that moment, plus the archived changes up to it. The original tenant isn't touched. A tenant whose tables are split over several shards comes back as it stood at that moment on every shard: a transaction that wrote to several shards is restored whole or not at all. `--to now` restores the newest state the whole archive holds: one moment for every shard and stream partition of the tenant, the latest one up to which each one's archive holds every change (the restore's answer gives it as `cut`). On a cluster each node uploads the archive of the shards it leads at least every 30 seconds, so that moment can trail the newest write by about as long. A moment some shard's archive doesn't hold yet (one in the last few seconds, or the newest state right after `tenant backup`, until every shard's archive reaches the backup) is refused with 39470 `ER_SPRIG_SHARD_BUSY`, naming the shard and how far its archive reaches; `sprigctl` tries again for up to a minute while the archive catches up. When the restore is refused for now because a shard's leadership is moving (error 39110), `sprigctl` tries again for up to a minute. `tenant backup` does the same with a refusal that says to retry, such as 39470 `ER_SPRIG_SHARD_BUSY` while a node that just restarted catches up its stream log.
- A restore to a moment after a table was split or merged brings the split or merge back with the rows written since. **Redo restores made before 13 December 2026** to a moment after a split or merge: those builds brought that table's range back as it stood at the split, not at the moment, while reporting the moment as reached. Backups and archives taken by older builds restore correctly with the new one. Restores to `now` were not affected.
- `backup-check` rebuilds the tenant as of a moment in a scratch engine on the gateway and prints its checksum, without creating anything.
- After `sprigctl tenant delete`, the tenant's backups stay until their retention ends, and `backups`, `restore`, `backup-check` and `backup-shred` reach them with `--tenant-id <id>` in place of the name, which no longer resolves. A restore by id names its tenant `tenant-<id>-restored` unless `--as` says otherwise.
- A time is `now`, an RFC 3339 time (`2026-11-23T15:45:00+05:30`), milliseconds since the epoch, or a duration ago (`-30s`, `-15m`, `-2h`, `-1d`).

| Setting | Default | Meaning |
|---|---|---|
| `backup.enabled` | `true` | Back up the tenant: the daily backup and the continuous archive |
| `backup.location` | empty | Where backups go: an absolute path, `file:///path`, or `s3://bucket/prefix?endpoint=URL&region=R`. Empty: `<engine dir>/backups` |
| `backup.pitr_days` | `7` | Any moment in this many past days can be restored |
| `backup.daily_keep_days` | `30` | Daily backups are kept this many days |
| `backup.daily_hour` | `2` | The hour (UTC) after which each day's backups are taken |
| `backup.rate_mb_per_sec` | `32` | How fast a backup reads the engine (0: no limit) |

All are operator-only. On the node, `SPRIGDB_BACKUP_KEY_FILE` names the installation's backup key (default `<engine dir>/backup.key`, made on first use), `SPRIGDB_BACKUP_LOCATION` the default location, and `SPRIGDB_BACKUP=off` turns the service off.

**Keep a copy of the backup key off the node.** Backups can't be read without it. Each tenant's backups are sealed with backup keys of the tenant's own, kept in the backup location under `keys/<tenant>/` and wrapped by that key file; destroying them makes every backup of the tenant unreadable (see [Encryption at rest](../security/encryption-at-rest.md)).

**On replicated nodes**, only the node that leads a tenant's unit archives it and takes its daily backup, and a change of leader hands that to the new leader. Give every node the same `SPRIGDB_BACKUP_LOCATION` (or `backup.location`), on object storage or a directory every node mounts, and a copy of the same key file. With the default location, each node's backups stay on its own disk.

### Gaps in the archive

A restore to a moment needs every change from the backup up to that moment. If a unit's archive misses some entries (a gap), a restore to any later moment fails with 39999 (`the archive of tenant T's unit U has a gap at log entry N ...`) until a newer backup holds the unit. Moments before the gap still restore, and the tenant's current data isn't affected. A gap comes from an archive that fell behind for longer than the node's log keeps entries for it, for example while the backup location couldn't be reached.

- **A new backup follows a gap by itself.** The node that leads the tenant's own unit takes it, and moments from that backup on restore again. Moments between the gap and that backup can't be restored. When a shard of the tenant is led on another node, or was when the gap was made, the tenant's leader reads that shard's archive at most once a minute and takes the backup when it lacks an entry after the tenant's newest backup. A shard made after that backup is read from its first archived entry. The backup waits until the leader's own copy of the shard holds the missing entries, so that it covers them. Expect the backup within about a minute of the gap, plus the time the backup takes. The tenant's leader logs a warning when it finds one: `archive gap: a unit of this tenant lacks an entry after the tenant's newest backup ...`.
- **A move uploads the archive before a copy leaves.** Before a move takes one of a unit's copies off a node (`sprigctl unit move` or the balancer), and before a new copy that joined from a snapshot gets a vote, the unit's leader uploads the unit's archive up to what it has applied. This usually takes tens of milliseconds, and nothing with backups off. So a move that replaces every copy of a unit keeps point-in-time restore. The move waits at most 10 s for it, however slow the backup location is, and other moves on the node don't wait behind it. Past that, the move goes on with a warning (`move: the unit's archive didn't reach what this leader applied in time; ...`), and the gap is found and followed by a backup as above. The move's info lines give the upload's time as `archive_ms`.
- **Two cases need a backup by hand** after an `archive gap` warning:
  - A shard none of whose copies is on the node that leads the tenant's own unit. A backup taken there can't hold the shard, so no new backup covers the gap. Move a copy of the shard to that node, then run `sprigctl tenant backup <tenant>`.
  - A tenant whose backups go to each node's own directory (the default location, with no shared mount). Nodes can't read each other's archives, so the tenant's leader doesn't check the other units, and a gap on another node shows only in that node's log or at a restore. Run `sprigctl tenant backup <tenant>` when that node logs an `archive gap` warning.

### A restore that didn't finish

A restore first removes what the target tenant held. If the node stops during the restore (killed, crashed, lost power), or the restore fails after its first write, the tenant holds neither its old data nor all of the restored data. SprigDB marks it, on every copy, and refuses it rather than show a part-written tenant: logins, session tokens and every protocol answer 39561 `ER_SPRIG_RESTORE_UNFINISHED`, and open sessions close with it. Backups and the controller's own jobs still reach the tenant.

```sh
sprigctl --endpoint https://node1.example.com:8443 tenant restore-status acme-restored
# finish it: run the same restore again into the held tenant
sprigctl --endpoint https://node1.example.com:8443 tenant restore acme --to 2026-11-23T10:15:00Z --as acme-restored --retry
# or leave the tenant empty and open it again (audited)
sprigctl --endpoint https://node1.example.com:8443 tenant restore-cancel acme-restored --reason "restore abandoned" --empty
```

- `restore-status` shows the restore that holds the tenant.
- `restore ... --retry` runs the restore again into a tenant an unfinished restore holds; without `--retry`, `restore` refuses a name that exists. When it finishes, the tenant takes clients again.
- `restore-cancel --reason <why> --empty` empties every unit the restore wrote, brings back the tenant's own catalog records from before the restore (its accounts and settings), writes the reason to the audit log, and opens the tenant again.
- The node's `sprig_backup_restores_unfinished` gauge counts held tenants, and `sprig_backup_restore_sessions_closed_total` the sessions closed because of one.

## Export a tenant

```sh
sprigctl tenant export acme --to /backups/acme-2026-11-13 \
    --gateway gw.fra1.internal:3306 --user acme.admin --password 's3cret-Passw0rd' \
    --tls-ca /etc/sprigdb/tls/ca.pem
```

| Flag | Environment | Meaning |
|---|---|---|
| `--to <dir>` | | A new or empty directory |
| `--gateway <host:port>` | `SPRIGCTL_GATEWAY` | A gateway's MySQL or MariaDB listener |
| `--user <tenant>.<user>` | | A tenant administrator's login |
| `--password` | `SPRIGCTL_GATEWAY_PASSWORD` | Its password. Prefer the variable, so the password isn't in your shell history. |
| `--tls-ca <file>` | | Verify the gateway's certificate against this CA |
| `--tls-insecure` | | Accept any certificate (development only) |

Schemas, rows and grants travel through the gateway's normal SQL path, under logical names, so an export loads into any tenant. The Admin API carries what SQL can't: password verifiers and setting rows with their bounds. `sprigctl` also needs to reach the Admin API (`--endpoint`).

All rows are read in one `START TRANSACTION WITH CONSISTENT SNAPSHOT`, so the export is consistent as of one moment.

### What's in the directory

```text
manifest.json       format, tenant and time; per database its CREATE DATABASE;
                    per table its CREATE statement, row count and checksum
accounts.json       users with their password verifiers and SQL roles, and each
                    account's SHOW GRANTS lines
settings.json       the tenant's own setting rows (tenant, database and object scope)
data/<db>/<t>.sql   one INSERT per line, at most 512 KB each
```

The export holds password verifiers and all the tenant's data. Store it as you would a database backup: encrypted, with restricted access.

### What isn't carried

- Triggers, stored routines and events: listed in the manifest's `skipped`, not exported.
- Automatic indexes: left out on purpose; the target's own automatic indexing decides.
- Only what the MySQL protocol shows as tables and views is exported. Other data models aren't carried yet.

## Import a tenant

```sh
sprigctl tenant import /backups/acme-2026-11-13 --into acme-restore --create \
    --gateway gw.fra1.internal:3306 --user acme-restore.admin --password 's3cret-Passw0rd'
```

| Flag | Meaning |
|---|---|
| `<from>` | The export directory |
| `--into <tenant>` | The target tenant |
| `--create` | Create the target tenant first |
| `--verify-only` | Only compare the target with the export; change nothing |
| `--gateway`, `--user`, `--password`, `--tls-ca`, `--tls-insecure` | As for export; `--user` is a login of the **target** tenant |

The import runs in this order:

1. Create the tenant (`--create`).
2. Create the accounts with their verifiers, so the source's passwords log in to the target. Accounts that held `SPRIG_TENANT_ADMIN` become tenant administrators. Accounts that already exist are left alone and noted.
3. Logged in through the gateway: databases, tables, rows, views, roles and grants.
4. The setting rows.
5. Verify.

Because the accounts come first, `--user` can be one of the source's administrators under the target's name: `acme-restore.admin` with `acme.admin`'s password.

### Verification

Each table's checksum is independent of row order: the sum, modulo 2^128, of the first 16 bytes of each row's SHA-256 over its values as the text protocol returns them (NULL marked apart from the empty string), together with the row count. `import` recomputes every table's checksum on the target and compares it, and every account's grants, with the manifest. Any difference fails with 39971 `ER_SPRIG_IMPORT_VERIFY_FAILED` and lists what differs.

To check a tenant against an export later, without changing anything:

```sh
sprigctl tenant import /backups/acme-2026-11-13 --into acme --verify-only \
    --gateway gw.fra1.internal:3306 --user acme.admin
```

## Back up etcd

etcd holds the control plane: tenants and their homes, the units' descriptors and the node records, settings at global, dc and cluster scope, operators, and jobs. Tenants' data isn't in etcd.

```sh
etcdctl --endpoints https://etcd-fra1-0:2379 \
    --cacert /etc/sprigdb/tls/ca.pem --cert /etc/sprigdb/tls/cert.pem --key /etc/sprigdb/tls/key.pem \
    snapshot save /backups/etcd-fra1-$(date -u +%Y%m%dT%H%M%SZ).db
```

Snapshot every DC tier and the global tier. In single-etcd mode, one snapshot covers both.

Keep etcd small: the Ansible role and the Helm chart set up periodic auto-compaction and a daily defragmentation of each member. See [Deploying on VMs](deploy-vms.md) and [Deploying on Kubernetes](deploy-kubernetes.md).

## Back up the secrets

Restored data is useless without the files that open it. Keep a copy of these, separately from the data backups and off the hosts:

- each node's backup key (`SPRIGDB_BACKUP_KEY_FILE`);
- `workload_key_file`, which sealed query samples are encrypted under;
- Admin API and service tokens, and the TLS CA and keys.

## Related

- [Data centres](data-centres.md)
- [Clusters](clusters.md)
- [Shards and table groups](../concepts/shards-and-table-groups.md)
- [Shard split and merge problems](../troubleshooting/sharding-and-moves.md)
- [sprigctl](../tools/sprigctl.md)
