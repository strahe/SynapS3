---
title: 健康检查与指标
description: 读取 SynapS3 的健康检查端点、仪表盘监控和 Prometheus 指标。
---

# 健康检查与指标

Admin 监听地址提供无需认证的 `/healthz`，以及需要 Admin 认证的 `/metrics`。

## 健康检查

```bash
curl http://127.0.0.1:9090/healthz
```

| 响应 | HTTP 状态码 | 含义 |
| --- | --- | --- |
| `{"status":"ok"}` | `200` | 数据库可达，缓存目录存在，后台任务正常运行。 |
| `{"status":"warning","warnings":[...]}` | `200` | SynapS3 正常提供服务，但有情况需要处理。`warnings` 中列出 `funds: payment runway is under 30 days`、`funds: payment runway has expired` 和 `cache: LRU eviction is paused` 中的一项或多项。 |
| `{"status":"setup"}` | `200` | 缺少必需设置或设置无效。只能使用 Admin 设置，不提供 S3 API。 |
| `{"status":"unhealthy","errors":[...]}` | `503` | 有检查项失败。`errors` 中包含 `db: unreachable`、`cache: directory not found` 或 `worker/tasks: not responding`。 |

`warning` 和 `setup` 同样返回 `200`，只检查 HTTP 状态码的探针会把它们当作健康。请检查 `status` 字段。

`worker/tasks: not responding` 表示后台任务处理已停止上报活动，即使当前没有上传也会出现。

`synaps3 admin status` 显示健康状态和警告、版本、运行时长、缓存用量和后台任务状态。在设置模式下，它会列出需要修正的设置。

## 仪表盘监控

**Overview** 页面显示：

- **Process resources**：SynapS3 的 CPU 使用量（核数）和常驻内存。
- **Application traffic**：上传和下载速率。**Client** 统计 S3 和仪表盘的对象传输；**Storage** 统计 SynapS3 与存储提供方之间的传输。测速和存储提供方之间的复制不计入。信息按钮显示采样时间和启动以来的字节数。

图表每 15 秒采样一次，保留一小时。重启会清空历史；需要更长保留时间时使用 Prometheus。

## Prometheus 指标

同一主机上的 Prometheus 可以用 Basic 认证抓取 Admin 监听地址：

```yaml
scrape_configs:
  - job_name: synaps3
    static_configs:
      - targets: ["127.0.0.1:9090"]
    metrics_path: /metrics
    basic_auth:
      username: admin
      password_file: /run/secrets/synaps3-admin-password
```

容器中的 Prometheus 无法访问宿主机的回环地址。把 `admin.addr` 绑定到只有 Prometheus 能访问的私有网络接口，保持 Admin 认证开启，并且不要公开该端口。

| 指标 | 含义 |
| --- | --- |
| `synaps3_backend_object_operations_total` | 按类型和状态统计的 S3 对象操作数。 |
| `synaps3_transfer_bytes_total` | 按 `scope`（`client`、`storage`）和 `direction`（`upload`、`download`）统计的对象字节数。重启后归零。 |
| `synaps3_cache_used_bytes` | 缓存磁盘用量。 |
| `synaps3_cache_hits_total`、`synaps3_cache_misses_total` | 命中缓存的读取数和未命中的读取数。 |
| `synaps3_task_queue_depth` | 按类型和状态统计的等待中和运行中任务数，不含失败任务。 |
| `synaps3_object_state_distribution` | 按状态（`cached`、`uploading`、`committing`、`replicating`、`stored`、`failed`、`database`）统计的对象数。 |
| `synaps3_database_metrics_collection_success` | 按 `collection`（`tasks`、`objects`）区分：上一次采集成功为 `1`，否则为 `0`。 |
| `synaps3_database_metrics_last_success_timestamp_seconds` | 按 `collection` 区分：上一次采集成功的时间，Unix 秒。 |
| `synaps3_cache_lru_eviction_paused` | 缓存访问时间无法保存、LRU 淘汰因此暂停时为 `1`，访问时间保存成功后恢复为 `0`。见[缓存已满](./troubleshooting.md#缓存已满)。 |
| `synaps3_cache_deletion_deferred_total` | 按任务 `type` 区分：后台任务因缓存数据正在使用而推迟删除的次数。 |
| `synaps3_wallet_fil_balance`、`synaps3_wallet_usdfc_balance` | 钱包地址持有的 FIL（用于 gas）和 USDFC。 |
| `synaps3_payment_account_funds_usdfc`、`synaps3_payment_account_available_funds_usdfc` | 支付账户中存入的 USDFC，以及其中没有被存储付款锁定的部分。 |
| `synaps3_payment_account_spend_usdfc_per_day` | 每天付给存储提供方的 USDFC。 |
| `synaps3_payment_account_runway_seconds` | 按当前费率，支付账户还能支付多久。没有付款时为 `+Inf`。 |
| `synaps3_wallet_metrics_collection_success` | 上一次钱包采集读到了全部数值为 `1`，否则为 `0`。 |
| `synaps3_wallet_metrics_last_success_timestamp_seconds` | 上一次完整的钱包采集的时间，Unix 秒。 |

`synaps3_task_queue_depth` 和 `synaps3_object_state_distribution` 每 30 秒采集一次，分别属于 `tasks` 和 `objects` 两个采集。钱包和支付账户的指标每 5 分钟采集一次。采集失败时保留上一次的值；使用这些值前先检查对应的采集状态指标。

## 告警建议

| 信号 | 处理 |
| --- | --- |
| `/healthz` 状态不是 `ok` | 见[故障排查](./troubleshooting.md#首先检查)。 |
| `synaps3_payment_account_runway_seconds < 2592000`（30 天） | 存入 USDFC，见[资金不足](./troubleshooting.md#资金不足)。 |
| `synaps3_wallet_fil_balance < 0.5` | 向钱包地址转入 FIL，每笔交易都需要 gas。阈值按你自己几天的 gas 用量调整。 |
| `time() - synaps3_wallet_metrics_last_success_timestamp_seconds > 900` | 钱包指标已经过期，见[存储提供方或 RPC 问题](./troubleshooting.md#存储提供方或-rpc-问题)。 |
| 缓存用量接近 `cache.max_size_gb` | 见[缓存已满](./troubleshooting.md#缓存已满)。 |
| 失败任务增加（`synaps3 admin task stats` 或 `GET /api/v1/tasks/stats`） | 见[失败任务](./troubleshooting.md#失败任务)。 |
| 存储提供方或数据集未通过健康检查 | 见[存储提供方或 RPC 问题](./troubleshooting.md#存储提供方或-rpc-问题)。 |
