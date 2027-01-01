---
title: 运行数据
description: 了解 SynapS3 的数据存放位置，以及如何备份和恢复。
---

# 运行数据

SynapS3 把配置和缓存对象放在本地磁盘上，把元数据放在 PostgreSQL 中。缓存里可能有尚未存到 Filecoin 的对象，数据库则记录每个对象存在哪里。两者都要放在持久存储上，并按[备份](#备份)一节的方法备份。缓存目录和存放 `config.toml` 的目录所在的文件系统都必须支持对目录执行 `fsync`。缓存所在的文件系统还必须支持硬链接。

## 存放位置

| 数据 | 默认位置 | 内容 |
| --- | --- | --- |
| `config.toml` | `~/.synaps3/` | 设置和 Admin 凭据；通常还包含数据库 DSN 和钱包私钥。 |
| `admin-initial-password` | `~/.synaps3/` | 非交互式 `synaps3 init` 或 `synaps3 admin-auth reset-password` 写入的 Admin 密码。 |
| `cache/` | `~/.synaps3/cache/`，或 `cache.dir` | 缓存的对象数据，包括尚未存到 Filecoin 的对象，以及隐藏的标识文件 `.synaps3-cache-id`。加密存储桶的对象在这里是加密的，分段上传的分段不加密。 |
| PostgreSQL 数据库 | `database.dsn` | 存储桶、对象、版本、副本、任务、钱包操作、S3 用户。S3 secret key 以明文保存。 |
| 环境变量中的密钥 | `.env` 或主机环境 | 私钥、DSN 和其他覆盖项。私钥也用于解密[加密存储桶](../concepts/data-visibility.md#加密存储桶)。 |

Docker 部署中，这些文件位于 `synaps3-data` 卷的 `/var/lib/synaps3/`，托管数据库位于 `synaps3-postgres-data` 卷。

`config.toml`、`admin-initial-password`、`.env` 和备份文件只允许运行 SynapS3 的账户读取。密码存入密码管理器后，删除 `admin-initial-password`，除非本机的 `synaps3 admin` 命令还要读取它。

## 缓存标识

隐藏文件 `.synaps3-cache-id` 把缓存目录和数据库绑定在一起。归档或移动目录时要保留这个文件。数据库绑定缓存后，SynapS3 每次启动都会检查 `cache.dir`。

| 缓存目录 | 启动行为 |
| --- | --- |
| 标识匹配，即使只剩标识文件 | 沿用原缓存 ID，恢复中断的任务。 |
| 目录不存在，或目录为空且没有标识文件 | 自动分配新 ID，旧 ID 失效。见[缓存磁盘丢失时](../operations/backup-recovery.md#缓存磁盘丢失时)。 |
| 标识不匹配、标识文件损坏，或有缓存数据但缺少标识文件 | 拒绝启动。见[启动失败](../operations/troubleshooting.md#启动失败)。 |

**每次启动前都要确认缓存盘已正确挂载。** 即使只是暂时挂载失败，空挂载点也可能触发自动换盘。不要在 SynapS3 运行时把旧盘挂回缓存目录，否则会遮住新写入的文件。

缓存数据完好但标识文件丢失或损坏时，停止 SynapS3，只能从本部署中缓存 ID 匹配的归档恢复该文件。换盘后，不要把旧盘的标识改成新盘的 ID。

首次绑定和每次换盘后，都要一起备份数据库和缓存。

## 备份

数据库可以在 SynapS3 运行时备份。数据库保存对象索引。恢复备份时，该备份之后写入的全部数据都会丢失。生产环境使用支持时间点恢复的 PostgreSQL 服务，并把备份保存在异地。PostgreSQL 的做法见[持续归档与时间点恢复](https://www.postgresql.org/docs/18/continuous-archiving.html)。只丢失数据库时的恢复，见[数据库丢失时](../operations/backup-recovery.md#数据库丢失时)。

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
5. 给数据库备份和打包文件标记同一个恢复点和缓存 ID，记录校验和，并逐一验证。
6. 启动 SynapS3，确认 `/healthz` 的状态为 `ok` 或 `warning`。

## 恢复顺序

1. 停止 SynapS3，并保持 S3 流量关闭。
2. 验证校验和，确认数据库备份和打包文件带有同一个恢复点标记。
3. 把数据库恢复到空数据库，再把配置和缓存恢复到空目录。
4. 确认恢复后的配置和凭据文件权限为 `0600`，属主是运行 SynapS3 的账户。
5. 启动写出该备份的 SynapS3 版本。
6. 检查 `/healthz`、`synaps3 admin task stats` 和失败任务，再通过 S3 API 读取一个已知对象。

缓存归档只能与同一恢复点的数据库备份一起恢复。只丢失数据库或只丢失缓存时，见[恢复矩阵](../operations/backup-recovery.md#恢复矩阵)。启动时报告数据库不兼容，见[数据库不兼容时](../operations/backup-recovery.md#数据库不兼容时)。
