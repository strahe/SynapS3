---
title: Backup and Recovery
description: Restore SynapS3 from a backup, and recover from a lost cache disk or database, an incompatible database, and other common failures.
---

# Backup and Recovery

A recovery point is the database backup, the matching configuration and cache archive, and the SynapS3 version that wrote them. Restoring one also needs the wallet private key. Back up and restore as described in [Runtime Data](../configuration/runtime-data.md); Docker commands are in [Back Up Docker Data](../getting-started/docker.md#back-up-docker-data).

## Verify After a Restart

```bash
curl http://127.0.0.1:9090/healthz
synaps3 admin settings get
synaps3 admin task stats
```

Health is `ok` or `warning`, the settings match the deployment, and tasks resume without new failures. Read a known object through the S3 API before you restore normal traffic.

## If the Database Is Incompatible

When startup reports `database contains an incompatible SynapS3 schema`, SynapS3 leaves the database unchanged.

1. Stop SynapS3 and confirm that `database.dsn` points to the intended database.
2. Keep that database and its matching cache unchanged. Do not edit them to get past the check.
3. Restore a verified backup into a new empty database and data directory with the version saved for that recovery point. Follow [Restore Order](../configuration/runtime-data.md#restore-order).

Starting with an empty database does not import buckets, objects, users, or tasks from the old one. The data sets created from the old database stay on chain and keep charging the wallet. Never run two SynapS3 databases with the same wallet at the same time.

## If the Cache Disk Is Lost

When the cache directory is lost and the database is intact, startup reports `the cache directory does not hold this database's cache`. First confirm that `cache.dir` points at the mounted cache volume. If the cached data is there but its identity file is missing, see [Cache Identity](../configuration/runtime-data.md#cache-identity) instead. If the cache is really lost:

1. Stop SynapS3.
2. Point `cache.dir` at an empty directory, or remove everything in the cache directory, including hidden files.
3. Run `synaps3 cache takeover` with the same configuration as SynapS3. It applies pending database migrations and lists what the takeover loses, without taking over the directory.
4. Read the list, then run `synaps3 cache takeover --yes`. A takeover cannot be undone.
5. Start SynapS3 and [verify it](#verify-after-a-restart).

Docker commands are in [Replace a Lost Cache](../getting-started/docker.md#replace-a-lost-cache).

The takeover loses the data of objects that existed only in the cache, and cancels multipart uploads in progress; clients must start those uploads again. The listed objects stay listed and show as unavailable. Uploading the same content to the same bucket again restores one unless the bucket is encrypted; a normal delete hides one. They cannot be permanently deleted while their upload work is pending. A listed object marked as awaiting provider confirmation has a copy at a storage provider and becomes readable if the provider confirms it.

## If the Database Is Lost

When the database is lost and the cache directory is intact:

1. Stop SynapS3 and keep S3 traffic off.
2. Verify the most recent database backup, then restore it into an empty database.
3. Start SynapS3 with the existing configuration and cache directory, then [verify it](#verify-after-a-restart).

Docker commands are in [Restore a Lost Database](../getting-started/docker.md#restore-a-lost-database).

Everything written after that backup is lost. Objects smaller than 127 bytes exist only in the database, so they have no other copy. SynapS3 removes cached files that the restored database does not know; a few can remain and keep using cache space. Objects whose upload finished after the backup can show as unavailable. Data sets created after the backup stay on chain and keep charging the wallet.

If startup reports `the cache directory belongs to another database`, the backup comes from another deployment, or was taken before a cache takeover or before the cache directory had its identity file; see [Cache Identity](../configuration/runtime-data.md#cache-identity).

## Recovery Matrix

| Situation | Recovery |
| --- | --- |
| A storage provider or the RPC endpoint is temporarily unavailable | Restore connectivity. Waiting work resumes on its own; retry only failed tasks. See [Failed Tasks](./troubleshooting.md#failed-tasks). |
| A storage provider is permanently gone | Replace it from the bucket's **Storage** tab. See [Replace a Storage Provider](../concepts/filecoin-storage-flow.md#replace-a-storage-provider). |
| The cache disk is full | See [Cache Full](./troubleshooting.md#cache-full). |
| The cache disk is lost and the database is intact | See [If the Cache Disk Is Lost](#if-the-cache-disk-is-lost). |
| The database is lost and the cache disk is intact | See [If the Database Is Lost](#if-the-database-is-lost). |
| The database volume is full | Stop S3 traffic, free space or grow the volume, then check health. |
| SynapS3 crashed | Restart it. Check health and task statistics, retry stopped batches, and review the result of any wallet operation that was running. |
| Startup reports an incompatible database | See [If the Database Is Incompatible](#if-the-database-is-incompatible). |
| The wallet private key is lost | There is no recovery. SynapS3 cannot start with the database, the wallet's funds cannot be used, and the objects of encrypted buckets cannot be read. |

Recover through the dashboard, Admin API, or CLI. Do not edit the SynapS3 database directly.
