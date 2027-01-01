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

Stop SynapS3 and check the mount before restarting. If the original disk is temporarily unavailable, wait for it to be mounted. If only the identity file is missing or damaged, see [Cache Identity](../configuration/runtime-data.md#cache-identity).

If the disk is lost and the database is intact, point `cache.dir` at a new empty directory, start SynapS3 and [verify it](#verify-after-a-restart). For Docker, see [Replace a Lost Cache](../getting-started/docker.md#replace-a-lost-cache).

SynapS3 automatically binds the new directory to the database. It leaves files on the old disk untouched and refuses to start with that disk again. It keeps object versions, remote replicas and part information for completed uploads.

| Cache in use | Incomplete S3 multipart uploads |
| --- | --- |
| New cache | SynapS3 immediately cancels every incomplete upload, even if no parts have arrived. |
| Original cache with a matching identity file | Background checks cancel an upload only if it had parts and all their files are missing. If some parts remain, reupload the missing ones with the same ID. |

Cancelled upload IDs return `NoSuchUpload`. Start a new multipart upload to continue.

Versions with no readable copy remain listed. A normal delete hides the object.

- For an unencrypted bucket, upload the same content to that bucket again to restore the lost version.
- In an encrypted bucket, uploading the same content creates a new version and cannot restore the old one. If the only copy was lost before transfer began, SynapS3 automatically cancels the upload once it confirms the loss. You can then permanently delete that version.
- A version awaiting provider confirmation becomes readable if the provider confirms its copy. Permanent deletion remains blocked while storage work is pending.

## If the Database Is Lost

When the database is lost and the cache directory is intact:

1. Stop SynapS3 and keep S3 traffic off.
2. Verify the most recent database backup with the [same cache ID](../configuration/runtime-data.md#cache-identity) as the disk, then restore it into an empty database.
3. Start SynapS3 with the existing configuration and cache directory, then [verify it](#verify-after-a-restart).

Docker commands are in [Restore a Lost Database](../getting-started/docker.md#restore-a-lost-database).

Everything written after that backup is lost. SynapS3 removes cached files that the restored database does not know; a few can remain and keep using cache space. Objects whose upload finished after the backup can show as unavailable. Data sets created after the backup stay on chain and keep charging the wallet.

If no database backup matches the current cache, [restore a complete recovery point](../configuration/runtime-data.md#restore-order).

## Recovery Matrix

| Situation | Recovery |
| --- | --- |
| A storage provider or the RPC endpoint is temporarily unavailable | Restore connectivity. Waiting work resumes on its own; retry only failed tasks. See [Failed Tasks](./troubleshooting.md#failed-tasks). |
| A storage provider is permanently gone | Replace it from the bucket's **Storage** tab. See [Replace a Storage Provider](../concepts/filecoin-storage-flow.md#replace-a-storage-provider). |
| The cache disk is full | See [Cache Full](./troubleshooting.md#cache-full). |
| The cache disk is lost and the database is intact | See [If the Cache Disk Is Lost](#if-the-cache-disk-is-lost). |
| The database is lost and the cache disk is intact | See [If the Database Is Lost](#if-the-database-is-lost). |
| The database volume is full | Stop S3 traffic, free space or grow the volume, then check health. |
| SynapS3 crashed | Confirm that the correct cache disk is mounted before restarting SynapS3. Check health and task statistics, retry stopped batches, and review the result of any wallet operation that was running. |
| Startup reports an incompatible database | See [If the Database Is Incompatible](#if-the-database-is-incompatible). |
| The wallet private key is lost | There is no recovery. SynapS3 cannot start with the database, the wallet's funds cannot be used, and data encrypted by SynapS3 cannot be decrypted. |

Recover through the dashboard, Admin API, or CLI. Do not edit the SynapS3 database directly.
