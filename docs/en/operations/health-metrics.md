---
title: Health and Metrics
description: Read the SynapS3 health endpoint, dashboard monitoring, and Prometheus metrics.
---

# Health and Metrics

The Admin listener serves `/healthz` without authentication and `/metrics` with Admin authentication.

## Health

```bash
curl http://127.0.0.1:9090/healthz
```

| Response | HTTP status | Meaning |
| --- | --- | --- |
| `{"status":"ok"}` | `200` | The database is reachable, the cache directory exists, and background tasks are running. |
| `{"status":"warning","warnings":[...]}` | `200` | SynapS3 is serving, but needs attention. `warnings` lists one or more of `funds: payment runway is under 30 days`, `funds: payment runway has expired`, and `cache: LRU eviction is paused`. |
| `{"status":"setup"}` | `200` | Required settings are missing or invalid. Only Admin settings are available; the S3 API is not served. |
| `{"status":"unhealthy","errors":[...]}` | `503` | A check failed. `errors` contains `db: unreachable`, `cache: directory not found`, or `worker/tasks: not responding`. |

`warning` and `setup` also return `200`, so a probe that checks only the HTTP status treats them as healthy. Check the `status` field.

`worker/tasks: not responding` means background task processing has stopped reporting activity, even if no upload is in progress.

`synaps3 admin status` shows the health status and warnings, version, uptime, cache usage, and background task status. In setup mode, it lists the settings that need fixing.

## Dashboard Monitoring

The **Overview** page shows:

- **Process resources**: SynapS3 CPU usage in cores and resident memory.
- **Application traffic**: upload and download rates. **Client** covers S3 and dashboard object transfers; **Storage** covers transfers between SynapS3 and storage providers. Speed tests and copies between storage providers are not counted. The information button shows sample times and bytes since startup.

Charts sample every 15 seconds and keep one hour. A restart clears the history; use Prometheus for longer retention.

## Prometheus Metrics

Prometheus on the same host can scrape the Admin listener with Basic authentication:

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

A Prometheus container cannot reach the host loopback address. Bind `admin.addr` to a private interface that only Prometheus can reach, keep Admin authentication enabled, and do not publish the port.

| Metric | Meaning |
| --- | --- |
| `synaps3_backend_object_operations_total` | S3 object operations by type and status. |
| `synaps3_transfer_bytes_total` | Object bytes by `scope` (`client`, `storage`) and `direction` (`upload`, `download`). Resets on restart. |
| `synaps3_cache_used_bytes` | Cache disk usage. |
| `synaps3_cache_hits_total`, `synaps3_cache_misses_total` | Reads served from the cache, and reads that missed it. |
| `synaps3_task_queue_depth` | Pending and running tasks by type and status. Failed tasks are not included. |
| `synaps3_object_state_distribution` | Objects by state (`cached`, `uploading`, `committing`, `replicating`, `stored`, `failed`, `database`). |
| `synaps3_database_metrics_collection_success` | By `collection` (`tasks`, `objects`): `1` if the last collection succeeded, otherwise `0`. |
| `synaps3_database_metrics_last_success_timestamp_seconds` | By `collection`: time of the last successful collection, in Unix seconds. |
| `synaps3_cache_lru_eviction_paused` | `1` when LRU eviction is paused because cache access times could not be saved. It returns to `0` once they are saved. See [Cache Full](./troubleshooting.md#cache-full). |
| `synaps3_cache_deletion_deferred_total` | By task `type`: times a background task postponed removing cached data because it was in use. |
| `synaps3_wallet_fil_balance`, `synaps3_wallet_usdfc_balance` | FIL (for gas) and USDFC held by the wallet address. |
| `synaps3_payment_account_funds_usdfc`, `synaps3_payment_account_available_funds_usdfc` | USDFC deposited in the payment account, and the part of it not locked for storage payments. |
| `synaps3_payment_account_spend_usdfc_per_day` | USDFC paid to storage providers per day. |
| `synaps3_payment_account_runway_seconds` | Time until the payment account can no longer pay at the current rate. `+Inf` when nothing is being paid. |
| `synaps3_wallet_metrics_collection_success` | `1` if the last wallet collection read every value, otherwise `0`. |
| `synaps3_wallet_metrics_last_success_timestamp_seconds` | Time of the last complete wallet collection, in Unix seconds. |

`synaps3_task_queue_depth` and `synaps3_object_state_distribution` are collected every 30 seconds, as the `tasks` and `objects` collections. Wallet and payment account metrics are collected every 5 minutes. A failed collection keeps the previous values; check its collection metrics before you trust them.

## What to Alert On

| Signal | Action |
| --- | --- |
| `/healthz` status is not `ok` | See [Troubleshooting](./troubleshooting.md#first-checks). |
| `synaps3_payment_account_runway_seconds < 2592000` (30 days) | Deposit USDFC; see [Low Funds](./troubleshooting.md#low-funds). |
| `synaps3_wallet_fil_balance < 0.5` | Send FIL to the wallet address; every transaction needs gas. Set the threshold to several days of your own gas use. |
| `time() - synaps3_wallet_metrics_last_success_timestamp_seconds > 900` | The wallet metrics are stale; see [Provider or RPC Issues](./troubleshooting.md#provider-or-rpc-issues). |
| Cache usage nears `cache.max_size_gb` | See [Cache Full](./troubleshooting.md#cache-full). |
| Failed tasks increase (`synaps3 admin task stats` or `GET /api/v1/tasks/stats`) | See [Failed Tasks](./troubleshooting.md#failed-tasks). |
| Storage providers or data sets fail health checks | See [Provider or RPC Issues](./troubleshooting.md#provider-or-rpc-issues). |
