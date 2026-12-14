---
title: 运行数据
description: 了解 SynapS3 的数据存放位置，以及如何备份和恢复。
---

# 运行数据

SynapS3 把配置和缓存对象放在本地磁盘上，把元数据和小于 127 字节的对象放在 PostgreSQL 中。缓存里可能有尚未存到 Filecoin 的对象，数据库则记录每个对象存在哪里。两者都要放在持久存储上，并按[备份](#备份)一节的方法备份。缓存目录和存放 `config.toml` 的目录所在的文件系统必须支持对目录执行 `fsync`（例如本地磁盘），否则 SynapS3 无法启动，也无法保存配置。

## 存放位置

| 数据 | 默认位置 | 内容 |
| --- | --- | --- |
| `config.toml` | `~/.synaps3/` | 设置和 Admin 凭据；通常还包含数据库 DSN 和钱包私钥。 |
| `admin-initial-password` | `~/.synaps3/` | 非交互式 `synaps3 init` 或 `synaps3 admin-auth reset-password` 写入的 Admin 密码。 |
| `cache/` | `~/.synaps3/cache/`，或 `cache.dir` | 缓存的对象数据，包括尚未存到 Filecoin 的对象，以及隐藏的标识文件 `.synaps3-cache-id`。加密存储桶的对象在这里是加密的，进行中的分段上传的分段不加密。 |
| PostgreSQL 数据库 | `database.dsn` | 存储桶、对象、版本、副本、任务、钱包操作、S3 用户，以及小于 127 字节的对象数据。S3 secret key 以明文保存。 |
| 环境变量中的密钥 | `.env` 或主机环境 | 私钥、DSN 和其他覆盖项。私钥也用于解密[加密存储桶](../concepts/data-visibility.md#加密存储桶)。 |

Docker 部署中，这些文件位于 `synaps3-data` 卷的 `/var/lib/synaps3/`，托管数据库位于 `synaps3-postgres-data` 卷。

`config.toml`、`admin-initial-password`、`.env` 和备份文件只允许运行 SynapS3 的账户读取。密码存入密码管理器后，删除 `admin-initial-password`，除非本机的 `synaps3 admin` 命令还要读取它。

## 缓存标识

标识文件把缓存目录和它的数据库绑定在一起。缓存目录属于另一个数据库，或缺少该数据库的缓存数据时，SynapS3 拒绝启动，见[启动失败](../operations/troubleshooting.md#启动失败)。归档或移动缓存目录时要保留这个文件。缓存数据完好但文件丢失或损坏时，从原目录，或从最近一次缓存接管之后打包的缓存归档中复制该文件，再启动 SynapS3。

没有副本时，从数据库重建该文件，不要接管缓存，否则只存在于缓存中的数据会被丢弃。停止 SynapS3，确认该目录就是本部署的缓存，然后以运行 SynapS3 的账户执行下面的命令；`SYNAPS3_DATABASE_DSN` 设为 `database.dsn` 的值，`cache.dir` 不是 `~/.synaps3/cache` 时替换该路径：

```bash
cache_id=$(psql "$SYNAPS3_DATABASE_DSN" --tuples-only --no-align --command='SELECT cache_id FROM deployment_identity') &&
  test -n "$cache_id" &&
  printf '%s\n' "$cache_id" > ~/.synaps3/cache/.synaps3-cache-id
```

然后启动 SynapS3。Docker 命令见[重建缓存标识文件](../getting-started/docker.md#重建缓存标识文件)。

数据库备份早于缓存目录的标识文件时，启动会拒绝并报告 `the cache directory belongs to another database`：

- 备份取自最近一次缓存接管之前时，把 `cache.dir` 指向空目录，再执行[缓存接管](../operations/backup-recovery.md#缓存磁盘丢失时)。
- 备份取自缓存目录有这个文件之前时，从本部署的缓存目录中删除该文件，再启动 SynapS3。SynapS3 会把该目录绑定到恢复的数据库，并按[数据库丢失时](../operations/backup-recovery.md#数据库丢失时)所述处理缓存。改用空的缓存目录时，SynapS3 直接启动；启动报告 `the cache directory does not hold this database's cache` 时，需要执行缓存接管。

文件一出现就要备份数据库，每次缓存接管之后也要备份。

## 备份

数据库可以在 SynapS3 运行时备份。它保存对象索引，以及小于 127 字节的对象的唯一副本，所以丢失数据库就会丢失上次备份之后写入的全部数据。生产环境使用支持时间点恢复的 PostgreSQL 服务，并把备份保存在异地。PostgreSQL 的做法见[持续归档与时间点恢复](https://www.postgresql.org/docs/18/continuous-archiving.html)。只丢失数据库时的恢复，见[数据库丢失时](../operations/backup-recovery.md#数据库丢失时)。

最简单的完整备份，是在 SynapS3 停止期间，取同一个恢复点的数据库和缓存。Docker 部署可以直接使用[备份 Docker 数据](../getting-started/docker.md#备份-docker-数据)中的命令。

1. 记录当前状态：

   ```bash
   curl http://127.0.0.1:9090/healthz
   synaps3 admin task stats
   synaps3 admin task list --status failed
   ```

2. 用服务管理器停止 SynapS3。SynapS3 运行期间打包的数据不一致。
3. 用 `pg_dump` 或数据库快照备份数据库。
4. 打包配置文件和缓存目录，包括隐藏文件。
5. 给数据库备份和打包文件标记同一个恢复点，记录校验和，并逐一验证。
6. 启动 SynapS3，确认 `/healthz` 的状态为 `ok` 或 `warning`。

## 恢复顺序

1. 停止 SynapS3，并保持 S3 流量关闭。
2. 验证校验和，确认数据库备份和打包文件带有同一个恢复点标记。
3. 把数据库恢复到空数据库，再把配置和缓存恢复到空目录。
4. 确认恢复后的配置和凭据文件权限为 `0600`，属主是运行 SynapS3 的账户。
5. 启动写出该备份的 SynapS3 版本。
6. 检查 `/healthz`、`synaps3 admin task stats` 和失败任务，再通过 S3 API 读取一个已知对象。

缓存归档只能与同一恢复点的数据库备份一起恢复。只丢失数据库或只丢失缓存时，见[恢复矩阵](../operations/backup-recovery.md#恢复矩阵)。启动时报告数据库不兼容，见[数据库不兼容时](../operations/backup-recovery.md#数据库不兼容时)。
