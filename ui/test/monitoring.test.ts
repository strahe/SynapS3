import assert from 'node:assert/strict'
import { test } from 'vitest'
import type { MonitoringPoint } from '../src/api/client'
import {
  formatMonitoringBytes,
  formatMonitoringCPU,
  formatMonitoringRate,
  isolatedMonitoringPoints,
  monitoringChartPoints,
  monitoringExpiresAt,
} from '../src/lib/monitoring'

test('monitoring charts break every series at a sampling gap without changing measured values', () => {
  const first: MonitoringPoint = {
    at: '2026-10-14T12:00:00Z',
    cpu_cores: 0,
    rss_bytes: 1024,
    client_upload_bytes_per_second: 0,
    client_download_bytes_per_second: null,
    storage_upload_bytes_per_second: 2,
    storage_download_bytes_per_second: 3,
    gap_before: false,
  }
  const second: MonitoringPoint = { ...first, at: '2026-10-14T12:01:00Z', gap_before: true, rss_bytes: 2048 }
  const rows = monitoringChartPoints([first, second])
  assert.equal(rows.length, 3)
  assert.equal(rows[0]?.cpu_cores, 0)
  assert.equal(rows[0]?.client_download_bytes_per_second, null)
  assert.deepEqual(rows[1], {
    timestamp: Date.parse('2026-10-14T12:00:30Z'),
    cpu_cores: null,
    rss_bytes: null,
    client_upload_bytes_per_second: null,
    client_download_bytes_per_second: null,
    storage_upload_bytes_per_second: null,
    storage_download_bytes_per_second: null,
  })
  assert.equal(rows[2]?.timestamp, Date.parse(second.at))
  assert.equal(rows[2]?.rss_bytes, 2048)
  assert.deepEqual(isolatedMonitoringPoints(rows, 'rss_bytes'), [
    { timestamp: Date.parse(first.at), value: 1024 },
    { timestamp: Date.parse(second.at), value: 2048 },
  ])
})

test('isolated monitoring markers include zero and omit missing values and connected runs per series', () => {
  const rows = [null, 0, null, 3, 4].map((cpu, timestamp) => ({
    timestamp,
    cpu_cores: cpu,
    rss_bytes: 1024,
    client_upload_bytes_per_second: null,
    client_download_bytes_per_second: null,
    storage_upload_bytes_per_second: null,
    storage_download_bytes_per_second: null,
  }))
  assert.deepEqual(isolatedMonitoringPoints(rows, 'cpu_cores'), [{ timestamp: 1, value: 0 }])
  assert.deepEqual(isolatedMonitoringPoints(rows, 'rss_bytes'), [])
  assert.deepEqual(isolatedMonitoringPoints(rows.slice(0, 1), 'rss_bytes'), [{ timestamp: 0, value: 1024 }])
})

test('monitoring rate and CPU formatting distinguishes missing values, idle, and small positive activity', () => {
  for (const [value, expected] of [
    [null, '—'],
    [0, '0 B/s'],
    [0.001, '<0.01 B/s'],
    [0.25, '0.25 B/s'],
    [1024, '1 KiB/s'],
  ] as const) {
    assert.equal(formatMonitoringRate(value), expected)
  }
  assert.equal(formatMonitoringCPU(null), '—')
  assert.equal(formatMonitoringCPU(0), '0 cores')
  assert.equal(formatMonitoringCPU(0.001), '<0.01 cores')
  assert.equal(formatMonitoringCPU(2.5), '2.5 cores')
})

test('monitoring totals format decimal byte strings without rounding through unsafe JavaScript integers', () => {
  assert.equal(formatMonitoringBytes('0'), '0 B')
  assert.equal(formatMonitoringBytes('1023'), '1023 B')
  assert.equal(formatMonitoringBytes('1536'), '1.5 KiB')
  assert.equal(formatMonitoringBytes('1073741824'), '1 GiB')
  assert.equal(formatMonitoringBytes('11821949021847552'), '10.5 PiB')
  assert.equal(formatMonitoringBytes('11315294063768371'), '10 PiB')
  assert.equal(formatMonitoringBytes('18446744073709551615'), '16 EiB')
})

test('monitoring freshness uses the last sample rather than a successful history request', () => {
  const sampledAt = '2026-10-14T12:00:00Z'
  const baseline = Date.parse(sampledAt)
  const data = { sampled_at: sampledAt, snapshot_at: sampledAt }
  assert.equal(baseline + 45_000 > monitoringExpiresAt(data, baseline), false)
  assert.equal(baseline + 45_001 > monitoringExpiresAt(data, baseline), true)
  assert.equal(baseline + 60_000 > monitoringExpiresAt({ ...data, sampled_at: null }, baseline), false)

  const receivedAt = baseline + 3 * 60 * 60 * 1000
  const delayed = { ...data, snapshot_at: '2026-10-14T12:00:30Z' }
  assert.equal(receivedAt + 10_000 > monitoringExpiresAt(delayed, receivedAt), false)
  assert.equal(receivedAt + 15_001 > monitoringExpiresAt(delayed, receivedAt), true)
  assert.equal(receivedAt - 10_000 > monitoringExpiresAt(delayed, receivedAt), false)
})
