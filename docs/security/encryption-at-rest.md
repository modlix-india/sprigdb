---
title: Encryption at rest
audience: [operator]
sidebar:
  order: 10
---

# Encryption at rest

A SprigDB node encrypts the files it writes. A copy of a node's disk, or of a file from it, can't be read without the node's key-encryption key (KEK). Backups are encrypted too, with keys of each tenant's own.

This page covers what is encrypted, the keys, how to keep them, and how to rotate them.

## What is encrypted

| Files | Where | Key |
|---|---|---|
| The commit logs | `raft/`, `raft-repl/` in the engine directory | the node key |
| The store (RocksDB: SST files, WAL, MANIFEST, its own log) | `rocksdb/` | the node key |
| Raft snapshot files of units moving between nodes | `raft-snapshots/` | the key of the unit's tenant on this node |
| The note blobs of stream appends | `raft-notes/` | the node key |
| Stream segments | `streams/` | the key of the stream's tenant |
| The change log (row changes kept for change streams and feeds) | `changes/` | the key of the unit's tenant |
| Vector index files | `vidx/` | the key of the unit's tenant |
| Full-text index files | `idx/` | the key of the unit's tenant |
| MongoDB `allowDiskUse` spill files | `doc.spill_dir` | a key that lives only in the process's memory |
| Backups (manifests, chunks, archived logs) | the backup location | the tenant's backup keys |

A few small files stay plain because they hold no data: the manifests of the stream log and the change log (offsets and lengths), the index definitions (`def.json`), and the summaries and empty pool files beside the note blobs.

On an encrypted node, full-text index files are read through a decrypting layer instead of being mapped into memory. Reads of stream segments, note blobs and change-log segments keep a small cache of decrypted bytes (`stream.plain_cache_mb`, 64 MiB by default, 0 to turn it off), so consumers reading the same data again don't pay for decryption twice; `sprig_stream_plain_cache_hits_total` and `_misses_total` show how well it works.

Every encrypted file starts with a 64-byte header that names its key. The rest is AES-256-CTR under a key made for that file alone. The store compresses its blocks before they are encrypted, so compression works as before. The measured cost of encrypting the commit log is within the noise of a write benchmark.

## The keys

- **The key-encryption key (KEK)** never encrypts data. It only wraps the data keys below. Every node of a data centre should have the same KEK.
  - Give it as `SPRIGDB_KEK` (64 hexadecimal characters), or as a file named by `SPRIGDB_KEK_FILE` holding the same.
  - With neither set, the key would be `<engine dir>/kek.key`, beside the data, which protects nothing if the disk leaks. A node refuses to start that way, or with `SPRIGDB_KEK_FILE` inside the engine directory, unless `SPRIGDB_KEK_DEV=allow` says it is a development node (the quick start and test clusters set it). It then makes `kek.key` and logs a warning.
- **Data keys** are random 32-byte keys, kept in `<engine dir>/keyring`, each wrapped by the KEK. There are node keys for files every tenant shares, and keys per tenant for one tenant's files on that node.
- **Backup keys** are random keys per tenant, kept in the backup location under `keys/<tenant>/`, each wrapped by the key in `SPRIGDB_BACKUP_KEY_FILE`. Every node that takes or restores backups needs the same backup key file.

**Losing the KEK loses the data.** Without it, the keyring doesn't open, and neither does any file of the node. Losing the backup key file loses every backup. Keep both outside the node, for example in your secret manager, with a copy kept apart from the backups themselves.

## Turning it on

New engine directories are encrypted. The node writes `<engine dir>/ENCRYPTION` when it creates the directory.

A directory made before encryption stays plaintext and logs a warning at start. To encrypt it, replace the replica: add a new node and move the units to it, or restore the tenants from backups onto an encrypted node.

`SPRIGDB_ENCRYPTION=off` makes new directories plaintext, for benchmarks only. An encrypted directory refuses to open with it.

## Kubernetes and VMs

Keep the KEK in a Secret (Kubernetes) or a file only root can read, outside the data volume. Point `SPRIGDB_KEK_FILE` at it. Do the same for `SPRIGDB_BACKUP_KEY_FILE`. Give every node the same two files.

The Helm chart does this from two Secrets: set `node.encryption.kekSecret` and `node.encryption.backupKeySecret` ([Deploy on Kubernetes](../operate/deploy-kubernetes.md#encryption-keys)).

## Rotation

- **The KEK:** wrapping the data keys again with a new KEK rewrites only the keyring, never the data (`sprigctl node keys rewrap`, below).
- **Data keys:** a new data key seals new files. Older files keep their key until compaction, log trimming or a segment roll rewrites them, and the older key stays in the keyring until no file names it.
- **Backup keys:** a new backup key per tenant seals new backups. Older backups keep opening with the older keys.

### Rotating and rewrapping a node's keys

`sprigctl node keys` works on one node's keys, through the Admin API of the node named by `--endpoint`. Run it on each node.

```sh
sprigctl node keys list --endpoint "$NODE_ADMIN"                  # the node's data keys and its KEK's id
sprigctl node keys rotate --tenant acme --endpoint "$NODE_ADMIN"  # a new key for acme's files; without --tenant, for the node's shared files
sprigctl node keys sweep --endpoint "$NODE_ADMIN"                 # files and bytes per key, and the older keys no file names
sprigctl node keys sweep --forget-unused --endpoint "$NODE_ADMIN" # also destroys those unused older keys
sprigctl node keys rewrap --kek-file /etc/sprigdb/kek-2.key --endpoint "$NODE_ADMIN"
```

After `rewrap`, set `SPRIGDB_KEK_FILE` to the new file before the node next starts: the keyring then opens only with the new KEK, and a start with the old one is refused. The file is read on the node, so give a path there.

A sweep also runs once a day on an encrypted node. Each sweep sets `sprig_encryption_files{key_version}` (files sealed with each key) and `sprig_encryption_plain_files` (files without encryption). A rotated key's count falls as compaction, log trimming and snapshots rewrite its files; at 0 it can be forgotten. A node whose engine isn't encrypted answers these commands with 39998.

## Shredding a dropped tenant

When `sprigctl tenant delete` drops a tenant, every node shreds its own copy within a few seconds of the delete: it removes the tenant's change-log, stream and index files, compacts the tenant's rows out of its store files, and then destroys the tenant's data keys. `sprigctl node keys list` then names no key of the tenant on that node. A node that was down during the delete finishes the shred when it next starts. An unencrypted node removes the files and rows the same way; it has no keys to destroy.

One copy lasts a little longer: the node's commit log can hold the tenant's last changes, sealed with the node's own key, until the log is trimmed. On a node that keeps copies for other nodes that is after up to about 64 MiB of later log writes; on a single node, after its next checkpoint (every 30 s).

A drop doesn't touch the tenant's backups: they stay restorable until their retention ends (`sprigctl tenant restore --tenant-id <id>`, see [Backups and moves](../operate/backups-and-moves.md)). Destroying a tenant's backup keys makes every copy of every backup of that tenant unreadable, wherever the copies are. `sprigctl` does it through a node that takes backups, by the tenant's name before the delete or by its id after it:

```sh
sprigctl tenant backup-shred acme --acknowledge-unreadable --endpoint "$NODE_ADMIN"
sprigctl tenant backup-shred --tenant-id 42 --acknowledge-unreadable --endpoint "$NODE_ADMIN"   # after the delete
```

By id, a deleted tenant's backups are looked for in the location the node's own `backup.*` settings name. If the tenant had a `backup.location` of its own, shred its backups before the delete. The node that ran the shred can't read the backups from then on; another node may still read them for up to 5 minutes, until its cached copy of the keys expires.

Without `--acknowledge-unreadable` it refuses and says why. The same call on the node's Admin API:

```sh
curl -X POST "$NODE_ADMIN/admin/v1/engine/backups:shred" \
  -H "authorization: Bearer $ADMIN_TOKEN" \
  -d '{"tenant": 42, "acknowledge_unreadable": true}'
```

This can't be undone. Do it only after the tenant's backups are no longer needed.
