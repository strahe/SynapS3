import assert from 'node:assert/strict'
import { test } from 'vitest'

import { buildSettingsPayload } from '../src/lib/settings-payload'
import { baseConfig } from './fixtures'

test('settings payload contains only actual edits, including false, zero and empty strings', () => {
  const initial = baseConfig()
  const form = baseConfig()
  assert.deepEqual(buildSettingsPayload(form, initial, {}), {})

  form.server.tls.enabled = false
  form.server.tls.cert_file = ''
  form.cache.lru_low_watermark_percent = 0
  form.filecoin.anchor_provider_tier = 'endorsed'

  assert.deepEqual(buildSettingsPayload(form, initial, {}), {
    server: { tls: { enabled: false, cert_file: '' } },
    cache: { lru_low_watermark_percent: 0 },
    filecoin: { anchor_provider_tier: 'endorsed' },
  })
})

test('settings payload includes editable s3 access logging fields', () => {
  const initial = baseConfig()
  const form = baseConfig()
  form.logging.s3_access.enabled = false
  form.logging.s3_access.level = 'debug'

  const payload = buildSettingsPayload(form, initial, {})

  assert.deepEqual(payload.logging?.s3_access, { enabled: false, level: 'debug' })
})

test('settings payload omits env-managed s3 access logging fields', () => {
  const initial = baseConfig()
  const form = baseConfig()
  form.logging.s3_access.enabled = false
  form.logging.s3_access.level = 'debug'

  const payload = buildSettingsPayload(form, initial, {
    'logging.s3_access.enabled': 'SYNAPS3_LOGGING_S3_ACCESS_ENABLED',
    'logging.s3_access.level': 'SYNAPS3_LOGGING_S3_ACCESS_LEVEL',
  })

  assert.deepEqual(payload, {})
})

test('settings payload includes the per-user bucket limit unless it is env-managed', () => {
  const initial = baseConfig()
  const form = baseConfig()
  form.s3.max_buckets_per_user = 25

  assert.equal(buildSettingsPayload(form, initial, {}).s3?.max_buckets_per_user, 25)
  const managed = buildSettingsPayload(form, initial, { 's3.max_buckets_per_user': 'SYNAPS3_S3_MAX_BUCKETS_PER_USER' })
  assert.equal(managed.s3?.max_buckets_per_user, undefined)
})

test('settings payload includes the new bucket encryption default unless it is env-managed', () => {
  const initial = baseConfig()
  const form = baseConfig()
  form.s3.encrypt_new_buckets = true

  assert.equal(buildSettingsPayload(form, initial, {}).s3?.encrypt_new_buckets, true)
  const managed = buildSettingsPayload(form, initial, { 's3.encrypt_new_buckets': 'SYNAPS3_S3_ENCRYPT_NEW_BUCKETS' })
  assert.equal(managed.s3?.encrypt_new_buckets, undefined)
})

test('settings payload includes S3 stall timeouts unless they are env-managed', () => {
  const initial = baseConfig()
  const form = baseConfig()
  form.server.read_stall_timeout = '30s'
  form.server.write_stall_timeout = '2m0s'

  const editable = buildSettingsPayload(form, initial, {})
  assert.equal(editable.server?.read_stall_timeout, '30s')
  assert.equal(editable.server?.write_stall_timeout, '2m0s')

  const managed = buildSettingsPayload(form, initial, {
    'server.read_stall_timeout': 'SYNAPS3_SERVER_READ_STALL_TIMEOUT',
    'server.write_stall_timeout': 'SYNAPS3_SERVER_WRITE_STALL_TIMEOUT',
  })
  assert.equal(managed.server?.read_stall_timeout, undefined)
  assert.equal(managed.server?.write_stall_timeout, undefined)
})

test('settings payload includes a changed provider requirement unless it is managed by the environment', () => {
  const initial = baseConfig()
  const form = baseConfig()
  form.filecoin.anchor_provider_tier = 'endorsed'

  assert.equal(buildSettingsPayload(form, initial, {}).filecoin?.anchor_provider_tier, 'endorsed')
  const managed = buildSettingsPayload(form, initial, {
    'filecoin.anchor_provider_tier': 'SYNAPS3_FILECOIN_ANCHOR_PROVIDER_TIER',
  })
  assert.deepEqual(managed, {})
})

test('settings payload includes editable filecoin observability fields', () => {
  const initial = baseConfig()
  const form = baseConfig()
  form.filecoin.observability.interval = '10m0s'
  form.filecoin.observability.timeout = '10s'
  form.filecoin.observability.concurrency = 4

  const payload = buildSettingsPayload(form, initial, {})

  assert.deepEqual(payload.filecoin?.observability, {
    interval: '10m0s',
    timeout: '10s',
    concurrency: 4,
  })
})

test('settings payload preserves environment ownership of automatic speed test settings', () => {
  const initial = baseConfig()
  const form = baseConfig()
  form.filecoin.upload_speed_test = { auto_scope: 'all', retest_interval: '1h0m0s' }

  for (const [envManaged, expected] of [
    [{}, { auto_scope: 'all', retest_interval: '1h0m0s' }],
    [
      { 'filecoin.upload_speed_test.auto_scope': 'SYNAPS3_FILECOIN_UPLOAD_SPEED_TEST_AUTO_SCOPE' },
      { retest_interval: '1h0m0s' },
    ],
    [
      { 'filecoin.upload_speed_test.retest_interval': 'SYNAPS3_FILECOIN_UPLOAD_SPEED_TEST_RETEST_INTERVAL' },
      { auto_scope: 'all' },
    ],
    [
      {
        'filecoin.upload_speed_test.auto_scope': 'SYNAPS3_FILECOIN_UPLOAD_SPEED_TEST_AUTO_SCOPE',
        'filecoin.upload_speed_test.retest_interval': 'SYNAPS3_FILECOIN_UPLOAD_SPEED_TEST_RETEST_INTERVAL',
      },
      undefined,
    ],
  ] as const) {
    assert.deepEqual(buildSettingsPayload(form, initial, envManaged).filecoin?.upload_speed_test, expected)
  }
})

test('settings payload omits env-managed filecoin observability fields', () => {
  const initial = baseConfig()
  const form = baseConfig()
  form.filecoin.observability.interval = '10m0s'
  form.filecoin.observability.timeout = '10s'
  form.filecoin.observability.concurrency = 4

  const payload = buildSettingsPayload(form, initial, {
    'filecoin.observability.interval': 'SYNAPS3_FILECOIN_OBSERVABILITY_INTERVAL',
    'filecoin.observability.timeout': 'SYNAPS3_FILECOIN_OBSERVABILITY_TIMEOUT',
    'filecoin.observability.concurrency': 'SYNAPS3_FILECOIN_OBSERVABILITY_CONCURRENCY',
  })

  assert.deepEqual(payload, {})
})

test('settings payload includes editable LRU watermarks', () => {
  const initial = baseConfig()
  const form = baseConfig()
  form.cache.lru_high_watermark_percent = 85
  form.cache.lru_low_watermark_percent = 70

  const payload = buildSettingsPayload(form, initial, {})

  assert.equal(payload.cache?.lru_high_watermark_percent, 85)
  assert.equal(payload.cache?.lru_low_watermark_percent, 70)
})

test('settings payload omits env-managed LRU watermarks', () => {
  const initial = baseConfig()
  const form = baseConfig()
  form.cache.lru_high_watermark_percent = 85
  form.cache.lru_low_watermark_percent = 70

  const payload = buildSettingsPayload(form, initial, {
    'cache.lru_high_watermark_percent': 'SYNAPS3_CACHE_LRU_HIGH_WATERMARK_PERCENT',
    'cache.lru_low_watermark_percent': 'SYNAPS3_CACHE_LRU_LOW_WATERMARK_PERCENT',
  })

  assert.equal(payload.cache?.lru_high_watermark_percent, undefined)
  assert.equal(payload.cache?.lru_low_watermark_percent, undefined)
})

test('settings payload includes the unified task engine settings', () => {
  const initial = baseConfig()
  const form = baseConfig()
  form.worker.tasks = {
    concurrency: 16,
    poll_interval: '3s',
    lease_duration: '3m0s',
    upload_concurrency: 6,
    commit_max_pieces: 16,
    commit_max_wait: '5s',
    removal_max_pieces: 101,
    removal_max_wait: '45m',
    commit_seal_on_cache_pressure: true,
    commit_max_backlog: 64,
  }

  const payload = buildSettingsPayload(form, initial, {})

  assert.deepEqual(payload.worker?.tasks, {
    concurrency: 16,
    poll_interval: '3s',
    lease_duration: '3m0s',
    upload_concurrency: 6,
    commit_max_pieces: 16,
    commit_max_wait: '5s',
    removal_max_pieces: 101,
    removal_max_wait: '45m',
    commit_seal_on_cache_pressure: true,
    commit_max_backlog: 64,
  })
})
