---
title: Runtime Data
description: Find where SynapS3 keeps its data, and how to back it up and restore it.
---

# Runtime Data

SynapS3 keeps its configuration and cached objects on local disk, and its metadata and objects smaller than 127 bytes in PostgreSQL. The cache can hold objects that are not on Filecoin yet, and the database records where every object is stored. Put both on durable storage, and back them up as described in [Back Up](#back-up). The cache directory and the directory that holds `config.toml` must be on a filesystem that supports `fsync` on directories, such as a local disk; otherwise SynapS3 cannot start or save its configuration.

## Layout

| Data | Default location | Contents |
| --- | --- | --- |
| `config.toml` | `~/.synaps3/` | Settings and Admin credentials; often the database DSN and wallet private key. |
| `admin-initial-password` | `~/.synaps3/` | Admin password written by a non-interactive `synaps3 init` or by `synaps3 admin-auth reset-password`. |
| `cache/` | `~/.synaps3/cache/`, or `cache.dir` | Cached object data, including objects not yet stored on Filecoin, and the hidden identity file `.synaps3-cache-id`. Objects of encrypted buckets are encrypted here; parts of multipart uploads in progress are not. |
| PostgreSQL database | `database.dsn` | Buckets, objects, versions, replicas, tasks, wallet operations, S3 users, and the data of objects smaller than 127 bytes. S3 secret keys are stored in plaintext. |
| Environment secrets | `.env` or host environment | Private key, DSN, and other overrides. The private key also decrypts [encrypted buckets](../concepts/data-visibility.md#encrypted-buckets). |

In the Docker deployment, the files are in `/var/lib/synaps3/` on the `synaps3-data` volume, and the managed database is on the `synaps3-postgres-data` volume.

Keep `config.toml`, `admin-initial-password`, `.env`, and backups readable only by the account that runs SynapS3. Delete `admin-initial-password` once the password is in a password manager, unless local `synaps3 admin` commands read it.

## Cache Identity

The identity file ties the cache directory to its database. SynapS3 refuses to start with a cache directory that belongs to another database, or one that is missing the database's cached data; see [Startup Fails](../operations/troubleshooting.md#startup-fails). Keep the file when you archive or move the directory. If the cached data is intact but the file is missing or damaged, copy the file from the original directory or from a cache archive taken after the last cache takeover, then start SynapS3 again.

If no copy exists, recreate the file from the database instead of taking over the cache, which would discard the data that exists only in the cache. Stop SynapS3, confirm that the directory is this deployment's cache, then run this as the account that runs SynapS3, with `SYNAPS3_DATABASE_DSN` set to `database.dsn` and `~/.synaps3/cache` replaced by `cache.dir` if it differs:

```bash
cache_id=$(psql "$SYNAPS3_DATABASE_DSN" --tuples-only --no-align --command='SELECT cache_id FROM deployment_identity') &&
  test -n "$cache_id" &&
  printf '%s\n' "$cache_id" > ~/.synaps3/cache/.synaps3-cache-id
```

Then start SynapS3. Docker commands are in [Recreate the Cache Identity File](../getting-started/docker.md#recreate-the-cache-identity-file).

Startup refuses a database backup that is older than the cache directory's identity file with `the cache directory belongs to another database`:

- For a backup taken before the last cache takeover, point `cache.dir` at an empty directory and run a [cache takeover](../operations/backup-recovery.md#if-the-cache-disk-is-lost).
- For a backup taken before the cache directory had this file, remove the file from this deployment's cache directory and start SynapS3. SynapS3 ties the directory to the restored database and treats the cache as described in [If the Database Is Lost](../operations/backup-recovery.md#if-the-database-is-lost). With an empty cache directory instead, SynapS3 starts directly, or needs a cache takeover when startup reports `the cache directory does not hold this database's cache`.

Back up the database as soon as the file exists, and after every cache takeover.

## Back Up

The database can be backed up while SynapS3 runs. It holds the object index and the only copy of objects smaller than 127 bytes, so losing it loses everything written since its last backup. For production, use a PostgreSQL service that supports point-in-time recovery, and keep backups off-site. PostgreSQL describes the procedure in [Continuous Archiving and Point-in-Time Recovery](https://www.postgresql.org/docs/18/continuous-archiving.html). To restore after losing only the database, see [If the Database Is Lost](../operations/backup-recovery.md#if-the-database-is-lost).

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
5. Label the database backup and the archive with the same recovery point, record checksums, and verify both.
6. Start SynapS3 and confirm that the `/healthz` status is `ok` or `warning`.

## Restore Order

1. Stop SynapS3 and keep S3 traffic off.
2. Verify the checksums, and confirm that the database backup and the archive carry the same recovery-point label.
3. Restore the database into an empty database, then restore the configuration and cache into an empty directory.
4. Confirm that the restored configuration and credential files have mode `0600` and belong to the SynapS3 account.
5. Start the SynapS3 version that wrote the backup.
6. Check `/healthz`, `synaps3 admin task stats`, and failed tasks, then read a known object through the S3 API.

Restore a cache archive only with the database backup of the same recovery point. When only the database or only the cache is lost, see the [Recovery Matrix](../operations/backup-recovery.md#recovery-matrix). If startup reports an incompatible database, see [If the Database Is Incompatible](../operations/backup-recovery.md#if-the-database-is-incompatible).
