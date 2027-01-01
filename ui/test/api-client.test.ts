import axios, { type AxiosAdapter, AxiosError, type InternalAxiosRequestConfig } from 'axios'
import { beforeEach, expect, test, vi } from 'vitest'
import {
  APIError,
  addAuthInvalidationListener,
  api,
  maxFOCUploadSize,
  objectVersionAlreadyCurrentCode,
  RequestError,
  setAdminCSRFToken,
  validateFOCUploadSize,
} from '@/api/client'
import { settingsErrorMessage } from '@/api/errors'

const csrfHeader = 'X-SynapS3-CSRF'
const credentials = { username: 'admin', password: 'test', remember: true }
const session = {
  username: 'admin',
  csrf_token: 'new-csrf',
  expires_at: '2030-01-01T00:00:00Z',
  refresh_after: '2029-01-01T00:00:00Z',
}
const file = new File(['payload'], 'report summary.txt', { type: 'text/plain' })
const adapter = vi.fn<AxiosAdapter>()
const invalidated = vi.fn()

function reply(data: unknown = {}, status = 200): AxiosAdapter {
  return async (config) => ({ data, status, statusText: '', headers: {}, config })
}

function holdReply(data: unknown, status = 200) {
  let release: () => void
  const pending = new Promise<void>((resolve) => {
    release = resolve
  })
  adapter.mockImplementationOnce(async (config) => {
    await pending
    return reply(data, status)(config)
  })
  return () => release()
}

function request(index = 0) {
  const config = adapter.mock.calls[index]?.[0]
  if (!config) throw new Error(`Missing request ${index}`)
  return config
}

function url(config: InternalAxiosRequestConfig) {
  return axios.getUri(config)
}

beforeEach(() => {
  const original = axios.defaults.adapter
  axios.defaults.adapter = adapter.mockReset().mockImplementation(reply())
  const unsubscribe = addAuthInvalidationListener(invalidated.mockClear())
  return () => {
    axios.defaults.adapter = original
    unsubscribe()
    setAdminCSRFToken('')
  }
})

test('login and refresh rotate the token for subsequent writes, logout clears it', async () => {
  adapter
    .mockImplementationOnce(reply(session))
    .mockImplementationOnce(reply({ ...session, csrf_token: 'refreshed' }))
    .mockImplementationOnce(reply('', 204))
  const { signal } = new AbortController()
  await api.login(credentials)
  await api.refreshAuthSession({ signal })
  await api.logout()
  await api.retryTask(1)
  expect(adapter.mock.calls.map(([config]) => url(config))).toEqual([
    '/api/v1/auth/login',
    '/api/v1/auth/refresh',
    '/api/v1/auth/logout',
    '/api/v1/tasks/1/retry',
  ])
  expect(JSON.parse(request().data)).toEqual(credentials)
  expect(request(1).signal).toBe(signal)
  expect(adapter.mock.calls.map(([config]) => config.headers.get(csrfHeader))).toEqual([
    undefined,
    'new-csrf',
    'refreshed',
    undefined,
  ])
})

test.each([200, 401, 403, 503])('logging out requires 204 and keeps the session after %i', async (status) => {
  setAdminCSRFToken('retained')
  adapter.mockImplementationOnce(reply({ error: 'Sign out unavailable' }, status))
  await expect(api.logout()).rejects.toMatchObject({ status })
  await api.retryTask(1)
  expect(request(1).headers.get(csrfHeader)).toBe('retained')
  expect(invalidated).not.toHaveBeenCalled()
})

test.each(['query', 'upload'])('a current %s returning 401 clears credentials', async (operation) => {
  setAdminCSRFToken('expired')
  adapter.mockImplementationOnce(reply('Unauthorized', 401))
  const pending = operation === 'query' ? api.getBuckets() : api.uploadBucketObject('bucket', { file, key: file.name })
  await expect(pending).rejects.toMatchObject({ status: 401 })
  await api.retryTask(1)
  expect(request(1).headers.has(csrfHeader)).toBe(false)
  expect(invalidated).toHaveBeenCalledTimes(1)
})

for (const operation of ['getAuthSession', 'refreshAuthSession', 'upload'] as const) {
  test.each([200, 401])(`${operation} ignores a previous session's delayed %i`, async (status) => {
    const finishPrevious = holdReply({ ...session, csrf_token: 'obsolete' }, status)
    adapter.mockImplementationOnce(reply(session))
    setAdminCSRFToken('old')
    const { signal } = new AbortController()
    const previous =
      operation === 'upload'
        ? api.uploadBucketObject('bucket', { file, key: file.name, signal })
        : api[operation]({ signal })
    await api.login(credentials)
    finishPrevious()
    await expect(previous).rejects.toMatchObject({ name: 'AbortError' })
    await api.retryTask(1)
    expect(request().signal).toBe(signal)
    expect(request(2).headers.get(csrfHeader)).toBe('new-csrf')
    expect(invalidated).not.toHaveBeenCalled()
  })
}

test('canceling an in-flight subject read reaches the transport and does not clear the session', async () => {
  const controller = new AbortController()
  adapter.mockImplementationOnce(
    (config) =>
      new Promise((_resolve, reject) => {
        config.signal?.addEventListener?.('abort', () => reject(new axios.CanceledError()))
      })
  )
  const subject = api.getTaskSubject('storage_commit_request', 'request:a/b', controller.signal)
  expect(url(request())).toBe('/api/v1/task-subjects/storage_commit_request/request%3Aa%2Fb')
  expect(request().signal).toBe(controller.signal)
  controller.abort()
  await expect(subject).rejects.toMatchObject({ name: 'AbortError' })
  expect(invalidated).not.toHaveBeenCalled()
  expect(adapter).toHaveBeenCalledTimes(1)
})

test('retry sends one empty POST and returns the successor, acknowledgement preserves the reviewed cutoff', async () => {
  const payload = { type: 'storage_store', failed_before: '2026-05-01T00:00:00.123456789Z' }
  adapter.mockImplementationOnce(reply({ task_id: 34 })).mockImplementationOnce(reply({ acknowledged: 3 }))
  await expect(api.retryTask(12)).resolves.toEqual({ task_id: 34 })
  await expect(api.acknowledgeTasks(payload)).resolves.toEqual({ acknowledged: 3 })
  expect(adapter).toHaveBeenCalledTimes(2)
  expect(url(request())).toBe('/api/v1/tasks/12/retry')
  expect(request().method).toBe('post')
  expect(request().data).toBeUndefined()
  expect(url(request(1))).toBe('/api/v1/tasks/acknowledge')
  expect(request(1).method).toBe('post')
  expect(JSON.parse(request(1).data)).toEqual(payload)
})

test('task and statistics filters select work or history explicitly', async () => {
  await api.getTasks({ cursor: 0, limit: 0 })
  await api.getTasks({ scope: 'history', type: 'storage_store', status: 'completed', cursor: 143, limit: 20 })
  await api.getTaskStats()
  await api.getTaskStats('history')
  expect(adapter.mock.calls.map(([config]) => url(config))).toEqual([
    '/api/v1/tasks?scope=work',
    '/api/v1/tasks?scope=history&type=storage_store&status=completed&limit=20&cursor=143',
    '/api/v1/tasks/stats?scope=work',
    '/api/v1/tasks/stats?scope=history',
  ])
})

test('bucket writes send CSRF and keep copy thresholds independent, including explicit null', async () => {
  setAdminCSRFToken('current')
  const bucket = { name: 'bucket-a', owner_access_key: 'owner-a', default_copies: 3, minimum_durable_copies: 2 }
  await api.createBucket(bucket)
  await api.updateBucketCopyPolicy(bucket.name, { minimum_durable_copies: null })
  await api.updateBucketCopyPolicy(bucket.name, { default_copies: 4 })
  await api.updateBucketOwner(bucket.name, 'owner-b')
  await api.deleteBucketObject(bucket.name, 'folder/file.txt')
  await api.restoreBucketObject(bucket.name, { key: 'folder/file.txt', delete_marker_version_id: 'marker' })
  await api.permanentlyDeleteDeletedBucketObject(bucket.name, {
    key: 'folder/file.txt',
    delete_marker_version_id: 'marker',
  })
  expect(adapter.mock.calls.map(([config]) => config.method)).toEqual([
    'post',
    'put',
    'put',
    'put',
    'delete',
    'post',
    'post',
  ])
  for (const [config] of adapter.mock.calls) {
    expect(config.headers.get(csrfHeader)).toBe('current')
    expect(config.headers.has('X-SynapS3-Settings-Write')).toBe(false)
  }
  expect(url(request())).toBe('/api/v1/buckets')
  for (const index of [1, 2]) expect(url(request(index))).toBe('/api/v1/buckets/bucket-a/copy-policy')
  expect(url(request(4))).toBe('/api/v1/buckets/bucket-a/objects?key=folder%2Ffile.txt')
  expect(JSON.parse(request().data)).toEqual(bucket)
  expect(JSON.parse(request(1).data)).toEqual({ minimum_durable_copies: null })
  expect(JSON.parse(request(2).data)).toEqual({ default_copies: 4 })
})

test('validation, health and provider checks send only the intended parameters and credentials', async () => {
  setAdminCSRFToken('current')
  const draft = { filecoin: { network: 'calibration', default_copies: 2 } }
  const settings = { server: { port: ':8080' } }
  const tiers = {
    approved_result: { success: true, attempted_at: '2026-09-25T10:00:00Z', checked_at: '2026-09-25T10:00:00Z' },
    endorsed_result: {
      success: false,
      attempted_at: '2026-09-25T10:00:00Z',
      error: 'Could not refresh endorsed providers',
    },
  }
  adapter.mockImplementationOnce(reply(tiers))
  await expect(api.refreshProviderTiers()).resolves.toEqual(tiers)
  await api.preflightFilecoin(draft)
  await api.validateSettings(settings)
  await api.refreshDataSetStorageHealth({ bucket: 'bucket-a' })
  const speedTest = { task_id: 42, state: 'testing' }
  adapter.mockImplementationOnce(reply(speedTest, 202))
  await expect(api.testProviderUploadSpeed('101')).resolves.toEqual(speedTest)
  adapter.mockImplementationOnce(reply({ queued: 3 }, 202))
  await expect(api.startAllUploadSpeedTests()).resolves.toEqual({ queued: 3 })
  expect(adapter.mock.calls.map(([config]) => url(config))).toEqual([
    '/api/v1/observability/provider-tiers/refresh',
    '/api/v1/filecoin/readiness/preflight',
    '/api/v1/settings/validate',
    '/api/v1/observability/data-sets/refresh?bucket=bucket-a',
    '/api/v1/observability/providers/101/upload-speed-test',
    '/api/v1/observability/providers/upload-speed-tests',
  ])
  for (const [config] of adapter.mock.calls) {
    expect(config.method).toBe('post')
    expect(config.headers.get(csrfHeader)).toBe('current')
    expect(config.headers.has('X-SynapS3-Observability-Refresh')).toBe(false)
    expect(config.headers.has('X-SynapS3-Settings-Write')).toBe(false)
  }
  expect(JSON.parse(request(1).data)).toEqual(draft)
  expect(JSON.parse(request(2).data)).toEqual(settings)
})

test('observability queries preserve zero offsets and omit empty filters', async () => {
  setAdminCSRFToken('current')
  await api.getObservabilityProviders({ status: 'degraded', provider_id: '101', limit: 20, offset: 0 })
  await api.getObservabilityDataSets({
    status: 'available',
    provider_id: '202',
    bucket: 'bucket-a',
    limit: 50,
    offset: 100,
  })
  await api.getObservabilityDataSets({ bucket_id: 3 })
  await api.getObservabilityProviders({ status: '' })
  await api.getObservabilityDataSets()
  expect(adapter.mock.calls.map(([config]) => url(config))).toEqual([
    '/api/v1/observability/providers?status=degraded&provider_id=101&limit=20&offset=0',
    '/api/v1/observability/data-sets?status=available&provider_id=202&bucket=bucket-a&limit=50&offset=100',
    '/api/v1/observability/data-sets?bucket_id=3',
    '/api/v1/observability/providers',
    '/api/v1/observability/data-sets',
  ])
  for (const [config] of adapter.mock.calls) expect(config.headers.has(csrfHeader)).toBe(false)
})

test('object queries preserve slash-only segments, whitespace and independent risk markers', async () => {
  expect(api.getObjectDownloadUrl('bucket a', 'reports/April summary.txt', 'version+a')).toBe(
    '/api/v1/buckets/bucket%20a/objects/download?key=reports%2FApril%20summary.txt&version_id=version%2Ba'
  )
  await api.getBucketObjects('bucket-a', {
    prefix: 'reports//',
    delimiter: '/',
    after: 'reports/2026/a.txt',
    limit: 50,
  })
  await api.getBucketStorageRiskVersions('bucket-a', {
    prefix: ' reports/ ',
    local_data_set_id: 42,
    key_marker: ' reports/a.txt ',
    version_marker: '01JMARKER',
    created_at_marker: '2026-05-24T12:00:00.123456789Z',
    stale_before: '2026-05-24T11:59:00.123456789Z',
    limit: 50,
  })
  expect(url(request())).toBe(
    '/api/v1/buckets/bucket-a/objects?prefix=reports%2F%2F&delimiter=%2F&after=reports%2F2026%2Fa.txt&limit=50'
  )
  expect(url(request(1))).toBe(
    '/api/v1/buckets/bucket-a/storage-health/affected-versions?prefix=+reports%2F+&local_data_set_id=42&key_marker=+reports%2Fa.txt+&version_marker=01JMARKER&created_at_marker=2026-05-24T12%3A00%3A00.123456789Z&stale_before=2026-05-24T11%3A59%3A00.123456789Z&limit=50'
  )
})

test('a file upload sends raw bytes once and waits for the response after the final progress event', async () => {
  setAdminCSRFToken('upload-token')
  const response = { key: 'reports/report summary.txt', version_id: 'version-1', size: file.size }
  const onProgress = vi.fn()
  const finished = vi.fn()
  const finishUpload = holdReply(response)
  const upload = api.uploadBucketObject('bucket a', { file, key: response.key, onProgress }).then(finished)
  const config = request()
  expect(config.method).toBe('post')
  expect(url(config)).toBe('/api/v1/buckets/bucket%20a/objects/upload?key=reports%2Freport%20summary.txt')
  expect(config.headers.get(csrfHeader)).toBe('upload-token')
  expect(config.headers.getContentType()).toBe('text/plain')
  expect(config.timeout).toBe(3600000)
  expect(config.data).toBe(file)
  config.onUploadProgress?.({ loaded: 1, bytes: 1, lengthComputable: false })
  expect(onProgress).not.toHaveBeenCalled()
  config.onUploadProgress?.({ loaded: 3, total: file.size, bytes: 2, lengthComputable: true })
  expect(onProgress).toHaveBeenLastCalledWith({ loaded: 3, total: file.size, percent: 43 })
  config.onUploadProgress?.({ loaded: file.size, total: file.size, bytes: 4, lengthComputable: true })
  expect(finished).not.toHaveBeenCalled()
  finishUpload()
  await upload
  expect(finished).toHaveBeenCalledWith(response)
  expect(adapter).toHaveBeenCalledTimes(1)
})

test('oversize uploads are rejected without sending any bytes', async () => {
  expect(validateFOCUploadSize(0)).toBeNull()
  expect(validateFOCUploadSize(maxFOCUploadSize)).toBeNull()
  expect(validateFOCUploadSize(2, 2)).toBeNull()
  const oversized = new File([], 'oversized.bin')
  Object.defineProperty(oversized, 'size', { value: maxFOCUploadSize + 1 })
  await expect(api.uploadBucketObject('bucket', { file: oversized, key: oversized.name })).rejects.toThrow(
    `File too large. Choose a file no larger than ${maxFOCUploadSize} bytes.`
  )
  const upload = api.uploadBucketObject('bucket', { file, key: file.name, maxObjectSize: 2 })
  await expect(upload).rejects.toBeInstanceOf(RequestError)
  await expect(upload).rejects.toThrow('File too large. Choose a file no larger than 2 bytes.')
  expect(adapter).not.toHaveBeenCalled()
})

test('an upload size rejection distinguishes bucket and proxy limits without exposing server details', async () => {
  for (const [body, message] of [
    [
      { error: 'EntityTooLarge: writing cache file: internal details' },
      'File too large. Choose a file no larger than 42 bytes.',
    ],
    ['<html>Request too large</html>', 'File too large. Choose a smaller file.'],
  ] as const) {
    adapter.mockImplementationOnce(reply(body, 413))
    await expect(api.uploadBucketObject('bucket', { file, key: file.name, maxObjectSize: 42 })).rejects.toMatchObject({
      name: 'APIError',
      status: 413,
      message,
    })
  }
})

test('upload timeout and network failures are actionable and never cause an automatic second write', async () => {
  adapter.mockRejectedValueOnce(new AxiosError('timeout of 3600000ms exceeded', 'ECONNABORTED'))
  const upload = api.uploadBucketObject('bucket', { file, key: file.name })
  await expect(upload).rejects.toBeInstanceOf(RequestError)
  await expect(upload).rejects.toThrow('Upload timed out')
  expect(adapter).toHaveBeenCalledTimes(1)
  adapter.mockRejectedValueOnce(new Error('private network details'))
  const transfer = api.fundWallet({ amount: '17', client_request_id: 'fund-1' })
  await expect(transfer).rejects.toBeInstanceOf(RequestError)
  await expect(transfer).rejects.toThrow('Could not reach the server')
  expect(adapter).toHaveBeenCalledTimes(2)
})

test('operator-facing errors keep actionable details and business codes', async () => {
  adapter.mockImplementationOnce(reply({ error: 'The local cache is full. Please retry later.' }, 503))
  await expect(api.uploadBucketObject('bucket', { file, key: file.name })).rejects.toThrow('The local cache is full.')
  adapter.mockImplementationOnce(reply({ error: 'provider error', code: 'price_list_changed' }, 409))
  await expect(
    api.startProviderReplacement('bucket', 17, {
      mode: 'automatic',
      client_request_id: 'replace-1',
      price_list_fingerprint: 'previous',
    })
  ).rejects.toMatchObject({
    name: 'APIError',
    code: 'price_list_changed',
    status: 409,
    message: expect.stringContaining('Prices have changed'),
  })
  adapter.mockImplementationOnce(reply({ code: objectVersionAlreadyCurrentCode }, 409))
  await expect(
    api.restoreBucketObjectVersion('bucket', { key: 'object', version_id: 'v1', expected_current_version_id: 'v2' })
  ).rejects.toMatchObject({ code: objectVersionAlreadyCurrentCode, status: 409 })
})

test('bucket copy policy errors explain the release threshold without exposing request field names', async () => {
  adapter.mockImplementationOnce(
    reply({ error: 'minimum_durable_copies cannot exceed the effective replica target' }, 400)
  )
  const update = api.updateBucketCopyPolicy('bucket', { minimum_durable_copies: 3 })
  await expect(update).rejects.toBeInstanceOf(RequestError)
  await expect(update).rejects.toMatchObject({
    message: 'The cache release threshold cannot exceed the replica target.',
  })
})

test('bucket naming errors explain the length, case and hyphen rules', async () => {
  adapter.mockImplementationOnce(
    reply(
      {
        error:
          'invalid bucket name: must be 3-63 lowercase alphanumeric characters or hyphens, cannot start or end with a hyphen',
      },
      400
    )
  )
  await expect(api.createBucket({ name: 'ABC', owner_access_key: 'owner' })).rejects.toMatchObject({
    message: 'Use 3 to 63 lowercase letters, digits or hyphens. Start and end with a letter or digit.',
  })
})

test('a long upload key explains the combined UTF-8 byte limit', async () => {
  adapter.mockImplementationOnce(reply({ error: 'object key exceeds 1024 UTF-8 bytes' }, 400))
  const key = `${'文'.repeat(340)}/${file.name}`
  await expect(api.uploadBucketObject('bucket', { file, key })).rejects.toMatchObject({
    message: 'Shorten the folder path or file name. The full object key must be at most 1024 UTF-8 bytes.',
  })
})

test.each([
  [404, 'S3 user not found', 'This S3 user no longer exists. Refresh the user list.'],
  [
    409,
    'S3 user owns 12 bucket(s); transfer bucket ownership before deleting',
    "Transfer this user's buckets before deleting it.",
  ],
] as const)('deleting an S3 user explains the %i response', async (status, error, message) => {
  adapter.mockImplementationOnce(reply({ error }, status))
  await expect(api.deleteS3User('owner')).rejects.toMatchObject({ status, message })
})

test('settings errors keep the offending fields and their validation constraints', async () => {
  const fields = [
    { field: 'worker.tasks.upload_concurrency', message: 'must be >= 1, got 0' },
    { field: 's3.region', message: 'A region is required.' },
  ]
  adapter.mockImplementationOnce(reply({ error: 'invalid settings', fields }, 400))
  await expect(api.updateSettings({})).rejects.toMatchObject({
    status: 400,
    fields,
    message: 'Upload concurrency: must be >= 1, got 0\nRegion: A region is required.',
  })
})

test('settings errors distinguish concurrency fields and prefer their visible labels', async () => {
  const fields = ['filecoin.observability.concurrency', 'worker.tasks.concurrency'].map((field) => ({
    field,
    message: 'must be >= 1, got 0',
  }))
  adapter.mockImplementationOnce(reply({ error: 'invalid settings', fields }, 400))
  const error = await api.updateSettings({}).catch((error: unknown) => error)
  expect(error).toMatchObject({
    fields,
    message: 'Observability concurrency: must be >= 1, got 0\nTask concurrency: must be >= 1, got 0',
  })
  const metadata = {
    'worker.tasks.concurrency': { label: 'Concurrent tasks', description: '', editable: true, secret: false },
  }
  expect(settingsErrorMessage(error, metadata)).toBe(
    'Observability concurrency: must be >= 1, got 0\nConcurrent tasks: must be >= 1, got 0'
  )
})

test('settings constraints use field labels in the explanation and retain keys for the form', async () => {
  const fields = [
    { field: 'worker.tasks.lease_duration', message: 'must be greater than worker.tasks.poll_interval' },
    {
      field: 'cache.lru_high_watermark_percent',
      message: '(70) must be greater than cache.lru_low_watermark_percent (80)',
    },
  ]
  adapter.mockImplementationOnce(reply({ error: 'invalid settings', fields }, 400))
  await expect(api.updateSettings({})).rejects.toMatchObject({
    fields: [
      { field: 'worker.tasks.lease_duration', message: 'must be greater than Task poll interval' },
      { field: 'cache.lru_high_watermark_percent', message: '(70) must be greater than LRU low watermark (%) (80)' },
    ],
    message:
      'Task lease duration: must be greater than Task poll interval\nLRU high watermark (%): (70) must be greater than LRU low watermark (%) (80)',
  })
})

test('unreadable responses and internal failures do not surface raw errors or status codes', async () => {
  adapter.mockImplementationOnce(reply('<html>proxy error</html>'))
  await expect(api.getBuckets()).rejects.toThrow(APIError)
  adapter.mockImplementationOnce(reply({ error: 'writing cache file: internal details' }, 500))
  await expect(api.getBuckets()).rejects.toMatchObject({
    status: 500,
    message: 'Could not complete the request. Please try again.',
  })
})

test.each([
  [409, 'S3 user owns 1 bucket(s); transfer bucket ownership before deleting. Internal details follow.'],
  [500, 'object key exceeds 1024 UTF-8 bytes: internal details'],
  [503, 'upstream request failed: 503 Service Unavailable'],
  [503, 'dial tcp 127.0.0.1:3100: connect: connection refused'],
  [409, 'The local cache is full. Please retry later. Internal details follow.'],
] as const)('unknown server errors are not displayable even when structured (%i, %s)', async (status, error) => {
  adapter.mockImplementationOnce(reply({ error, code: 'unrecognized_error' }, status))
  await expect(api.getBuckets()).rejects.toMatchObject({
    status,
    code: 'unrecognized_error',
    message: 'Could not complete the request. Please try again.',
  })
})
