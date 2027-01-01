---
title: Runtime Data
description: Find where SynapS3 keeps its data, and how to back it up and restore it.
---

# Runtime Data

SynapS3 keeps its configuration and cached objects on local disk and its metadata in PostgreSQL. The cache can hold objects that are not on Filecoin yet, and the database records where every object is stored. Put both on durable storage, and back them up as described in [Back Up](#back-up). Both the cache directory and the directory containing `config.toml` require a filesystem that supports directory `fsync`. The cache filesystem must also support hard links.

## Layout

| Data | Default location | Contents |
| --- | --- | --- |
| `config.toml` | `~/.synaps3/` | Settings and Admin credentials; often the database DSN and wallet private key. |
| `admin-initial-password` | `~/.synaps3/` | Admin password written by a non-interactive `synaps3 init` or by `synaps3 admin-auth reset-password`. |
| `cache/` | `~/.synaps3/cache/`, or `cache.dir` | Cached object data, including objects not yet stored on Filecoin, and the hidden identity file `.synaps3-cache-id`. Objects of encrypted buckets are encrypted here; parts of multipart uploads are not. |
| PostgreSQL database | `database.dsn` | Buckets, objects, versions, replicas, tasks, wallet operations, and S3 users. S3 secret keys are stored in plaintext. |
| Environment secrets | `.env` or host environment | Private key, DSN, and other overrides. The private key also decrypts [encrypted buckets](../concepts/data-visibility.md#encrypted-buckets). |

In the Docker deployment, the files are in `/var/lib/synaps3/` on the `synaps3-data` volume, and the managed database is on the `synaps3-postgres-data` volume.

Keep `config.toml`, `admin-initial-password`, `.env`, and backups readable only by the account that runs SynapS3. Delete `admin-initial-password` once the password is in a password manager, unless local `synaps3 admin` commands read it.

## Cache Identity

The hidden file `.synaps3-cache-id` ties the cache directory to the database. Keep it when you archive or move the directory. Once the database is bound to a cache, SynapS3 checks `cache.dir` at startup.

| Cache directory | Startup |
| --- | --- |
| Matching identity file, even if it is the only file | Reuse the same cache ID and resume interrupted work. |
| Missing directory or empty directory without an identity file | Automatically assign a new ID. The old ID becomes invalid. See [If the Cache Disk Is Lost](../operations/backup-recovery.md#if-the-cache-disk-is-lost). |
| Mismatched or damaged identity file, or cached data without an identity file | Refuse to start. See [Startup Fails](../operations/troubleshooting.md#startup-fails). |

**Check the cache mount before every start.** Even a temporary mount failure can leave an empty directory and trigger a cache replacement. Never mount the old disk over a running cache. It can hide newly written files.

If the cache data is intact but the file is missing or damaged, stop SynapS3 and restore the file only from an archive of this deployment with the same cache ID. Never rewrite an old disk's identity file to match a replacement cache.

Back up the database and cache together after the first binding and each replacement.

## Back Up

The database can be backed up while SynapS3 runs. It holds the object index. Restoring a backup loses everything written after that backup. For production, use a PostgreSQL service that supports point-in-time recovery, and keep backups off-site. PostgreSQL describes the procedure in [Continuous Archiving and Point-in-Time Recovery](https://www.postgresql.org/docs/18/continuous-archiving.html). To restore after losing only the database, see [If the Database Is Lost](../operations/backup-recovery.md#if-the-database-is-lost).

The simple complete backup is the database and the cache from the same recovery point, taken while SynapS3 is stopped. Docker deployments can use the commands in [Back Up Docker Data](../getting-started/docker.md#back-up-docker-data).

1. Record the current state:

   ```bash
   curl http://127.0.0.1:9090/healthz
   synaps3 admin task stats
   synaps3 admin task list --status failed
   ```

2. Stop SynapS3 with your service manager. An archive taken while SynapS3 runs is not consistent.
3. Back up the database with `pg_dump` or a database snapshot.
4. Archive the configuration file and the cache directory, including hidden files.
5. Label the database backup and the archive with the same recovery point and cache ID, record checksums, and verify both.
6. Start SynapS3 and confirm that the `/healthz` status is `ok` or `warning`.

## Restore Order

1. Stop SynapS3 and keep S3 traffic off.
2. Verify the checksums, and confirm that the database backup and the archive carry the same recovery-point label.
3. Restore the database into an empty database, then restore the configuration and cache into an empty directory.
4. Confirm that the restored configuration and credential files have mode `0600` and belong to the SynapS3 account.
5. Start the SynapS3 version that wrote the backup.
6. Check `/healthz`, `synaps3 admin task stats`, and failed tasks, then read a known object through the S3 API.

Restore a cache archive only with the database backup of the same recovery point. When only the database or only the cache is lost, see the [Recovery Matrix](../operations/backup-recovery.md#recovery-matrix). If startup reports an incompatible database, see [If the Database Is Incompatible](../operations/backup-recovery.md#if-the-database-is-incompatible).
