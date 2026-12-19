import assert from 'node:assert/strict'
import test from 'node:test'

import {
  APIError,
  addAuthInvalidationListener,
  api,
  maxFOCUploadSize,
  setAdminCSRFToken,
  validateFOCUploadSize,
} from '../src/api/client.ts'

test('task subject lookup encodes its identity and forwards cancellation', async () => {
  const originalFetch = globalThis.fetch
  const controller = new AbortController()
  let request: { url?: string; signal?: AbortSignal | null } = {}
  globalThis.fetch = (async (input, init) => {
    request = { url: String(input), signal: init?.signal }
    return new Response(JSON.stringify({ subject_type: 'storage_commit_request', subject_key: 'request:a/b' }))
  }) as typeof fetch
  try {
    await api.getTaskSubject('storage_commit_request', 'request:a/b', controller.signal)
  } finally {
    globalThis.fetch = originalFetch
  }
  assert.equal(request.url, '/api/v1/task-subjects/storage_commit_request/request%3Aa%2Fb')
  assert.equal(request.signal, controller.signal)
})

test('task retry creates a successor', async () => {
  const originalFetch = globalThis.fetch
  let request: { url?: string; method?: string; body?: BodyInit | null } = {}
  globalThis.fetch = (async (input, init) => {
    request = { url: String(input), method: init?.method, body: init?.body }
    return new Response(JSON.stringify({ task_id: 34 }), { status: 202 })
  }) as typeof fetch
  try {
    assert.deepEqual(await api.retryTask(12), { task_id: 34 })
    assert.deepEqual(request, { url: '/api/v1/tasks/12/retry', method: 'POST', body: undefined })
  } finally {
    globalThis.fetch = originalFetch
  }
})

class FakeXMLHttpRequest {
  static instances: FakeXMLHttpRequest[] = []

  upload: { onprogress: ((event: ProgressEvent) => void) | null } = { onprogress: null }
  method = ''
  url = ''
  headers = new Headers()
  body: XMLHttpRequestBodyInit | null = null
  status = 0
  responseText = ''
  timeout = 0
  withCredentials = false
  onload: (() => void) | null = null
  onerror: (() => void) | null = null
  ontimeout: (() => void) | null = null

  open(method: string, url: string) {
    this.method = method
    this.url = url
  }

  setRequestHeader(name: string, value: string) {
    this.headers.set(name, value)
  }

  send(body?: XMLHttpRequestBodyInit | null) {
    this.body = body ?? null
    FakeXMLHttpRequest.instances.push(this)
  }

  load(status: number, responseText: string) {
    this.status = status
    this.responseText = responseText
    this.onload?.()
  }
}

function installFakeXMLHttpRequest() {
  const original = globalThis.XMLHttpRequest
  FakeXMLHttpRequest.instances = []
  globalThis.XMLHttpRequest = FakeXMLHttpRequest as unknown as typeof XMLHttpRequest
  return () => {
    globalThis.XMLHttpRequest = original
  }
}

test('bulk task acknowledgement posts the operation filter and the cutoff', async () => {
  const originalFetch = globalThis.fetch
  const calls: Array<{ url: string; method?: string; body?: BodyInit | null }> = []
  globalThis.fetch = (async (input, init) => {
    calls.push({ url: String(input), method: init?.method, body: init?.body })
    return new Response(JSON.stringify({ acknowledged: 3 }), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    })
  }) as typeof fetch

  try {
    const result = await api.acknowledgeTasks({ type: 'storage_store', failed_before: '2026-09-12T08:30:00Z' })
    assert.equal(result.acknowledged, 3)
  } finally {
    globalThis.fetch = originalFetch
  }

  assert.equal(calls.length, 1)
  assert.equal(calls[0]?.url, '/api/v1/tasks/acknowledge')
  assert.equal(calls[0]?.method, 'POST')
  assert.deepEqual(JSON.parse(String(calls[0]?.body)), {
    type: 'storage_store',
    failed_before: '2026-09-12T08:30:00Z',
  })
})

test('admin login sends remember mode and refreshes the stored csrf token', async () => {
  const originalFetch = globalThis.fetch
  const calls: Array<{
    url: string
    method?: string
    headers: Headers
    body?: BodyInit | null
    signal?: AbortSignal | null
  }> = []
  globalThis.fetch = (async (input, init) => {
    const url = String(input)
    calls.push({
      url,
      method: init?.method,
      headers: new Headers(init?.headers),
      body: init?.body,
      signal: init?.signal,
    })
    if (url.endsWith('/auth/login')) {
      return new Response(
        JSON.stringify({
          username: 'admin',
          csrf_token: 'login-csrf-token',
          expires_at: '2026-08-01T00:00:00Z',
          refresh_after: '2026-07-31T12:05:00Z',
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      )
    }
    if (url.endsWith('/auth/refresh')) {
      return new Response(
        JSON.stringify({
          username: 'admin',
          csrf_token: 'refreshed-csrf-token',
          expires_at: '2026-08-01T00:05:00Z',
          refresh_after: '2026-07-31T12:10:00Z',
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      )
    }
    return new Response(null, { status: 204 })
  }) as typeof fetch

  const refreshController = new AbortController()
  try {
    setAdminCSRFToken('')
    await api.login({ username: 'admin', password: 'password', remember: true })
    await api.refreshAuthSession({ signal: refreshController.signal })
    await api.logout()
  } finally {
    setAdminCSRFToken('')
    globalThis.fetch = originalFetch
  }

  assert.equal(calls.length, 3)
  assert.equal(calls[0]?.url, '/api/v1/auth/login')
  assert.equal(calls[0]?.method, 'POST')
  assert.deepEqual(JSON.parse(String(calls[0]?.body)), {
    username: 'admin',
    password: 'password',
    remember: true,
  })
  assert.equal(calls[0]?.headers.get('X-SynapS3-CSRF'), null)
  assert.equal(calls[1]?.url, '/api/v1/auth/refresh')
  assert.equal(calls[1]?.method, 'POST')
  assert.equal(calls[1]?.headers.get('X-SynapS3-CSRF'), 'login-csrf-token')
  assert.equal(calls[1]?.signal, refreshController.signal)
  assert.equal(calls[2]?.url, '/api/v1/auth/logout')
  assert.equal(calls[2]?.headers.get('X-SynapS3-CSRF'), 'refreshed-csrf-token')
})

test('admin write mutations send csrf header', async () => {
  const originalFetch = globalThis.fetch
  const calls: Array<{ headers: Headers; method?: string }> = []
  globalThis.fetch = (async (_input, init) => {
    calls.push({ headers: new Headers(init?.headers), method: init?.method })
    return new Response(JSON.stringify({ id: 1, name: 'bucket-a', owner_access_key: 'owner-a', status: 'ready' }), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    })
  }) as typeof fetch

  try {
    setAdminCSRFToken('csrf-test-token')
    await api.createBucket({ name: 'bucket-a', owner_access_key: 'owner-a' })
    await api.updateBucketOwner('bucket-a', 'owner-b')
    await api.deleteBucketObject('bucket-a', 'folder/file.txt')
    await api.restoreBucketObject('bucket-a', {
      key: 'folder/file.txt',
      delete_marker_version_id: 'marker-1',
    })
    await api.permanentlyDeleteDeletedBucketObject('bucket-a', {
      key: 'folder/file.txt',
      delete_marker_version_id: 'marker-1',
    })
  } finally {
    setAdminCSRFToken('')
    globalThis.fetch = originalFetch
  }

  assert.equal(calls.length, 5)
  assert.equal(calls[0]?.method, 'POST')
  assert.equal(calls[0]?.headers.get('X-SynapS3-CSRF'), 'csrf-test-token')
  assert.equal(calls[0]?.headers.get('X-SynapS3-Settings-Write'), null)
  assert.equal(calls[1]?.method, 'PUT')
  assert.equal(calls[1]?.headers.get('X-SynapS3-CSRF'), 'csrf-test-token')
  assert.equal(calls[1]?.headers.get('X-SynapS3-Settings-Write'), null)
  assert.equal(calls[2]?.method, 'DELETE')
  assert.equal(calls[2]?.headers.get('X-SynapS3-CSRF'), 'csrf-test-token')
  assert.equal(calls[2]?.headers.get('X-SynapS3-Settings-Write'), null)
  assert.equal(calls[3]?.method, 'POST')
  assert.equal(calls[3]?.headers.get('X-SynapS3-CSRF'), 'csrf-test-token')
  assert.equal(calls[3]?.headers.get('X-SynapS3-Settings-Write'), null)
  assert.equal(calls[4]?.method, 'POST')
  assert.equal(calls[4]?.headers.get('X-SynapS3-CSRF'), 'csrf-test-token')
  assert.equal(calls[4]?.headers.get('X-SynapS3-Settings-Write'), null)
})

test('bucket policy mutations serialize target and cache-release thresholds independently', async () => {
  const originalFetch = globalThis.fetch
  const calls: Array<{ url: string; body: unknown }> = []
  globalThis.fetch = (async (input, init) => {
    calls.push({
      url: String(input),
      body: JSON.parse(init?.body?.toString() ?? '{}') as unknown,
    })
    return new Response(
      JSON.stringify({
        id: 1,
        name: 'bucket-a',
        owner_access_key: 'owner-a',
        default_copies: 3,
        minimum_durable_copies: 2,
        status: 'ready',
      }),
      { status: 200, headers: { 'Content-Type': 'application/json' } }
    )
  }) as typeof fetch

  try {
    await api.createBucket({
      name: 'bucket-a',
      owner_access_key: 'owner-a',
      default_copies: 3,
      minimum_durable_copies: 2,
    })
    await api.updateBucketCopyPolicy('bucket-a', { minimum_durable_copies: null })
    await api.updateBucketCopyPolicy('bucket-a', { default_copies: 4 })
  } finally {
    globalThis.fetch = originalFetch
  }

  assert.deepEqual(calls, [
    {
      url: '/api/v1/buckets',
      body: {
        name: 'bucket-a',
        owner_access_key: 'owner-a',
        default_copies: 3,
        minimum_durable_copies: 2,
      },
    },
    {
      url: '/api/v1/buckets/bucket-a/copy-policy',
      body: { minimum_durable_copies: null },
    },
    {
      url: '/api/v1/buckets/bucket-a/copy-policy',
      body: { default_copies: 4 },
    },
  ])
})

test('401 responses notify auth invalidation and clear csrf token', async () => {
  const originalFetch = globalThis.fetch
  let invalidations = 0
  const removeListener = addAuthInvalidationListener(() => {
    invalidations++
  })
  const calls: Array<{ headers: Headers; method?: string }> = []
  globalThis.fetch = (async (_input, init) => {
    calls.push({ headers: new Headers(init?.headers), method: init?.method })
    if (calls.length === 1) {
      return new Response(JSON.stringify({ error: 'admin authentication required' }), {
        status: 401,
        headers: { 'Content-Type': 'application/json' },
      })
    }
    return new Response(JSON.stringify({ id: 1, name: 'bucket-a', owner_access_key: 'owner-a', status: 'ready' }), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    })
  }) as typeof fetch

  try {
    setAdminCSRFToken('csrf-test-token')
    await assert.rejects(() => api.getOverview(), /admin authentication required/)
    await api.createBucket({ name: 'bucket-a', owner_access_key: 'owner-a' })
  } finally {
    removeListener()
    setAdminCSRFToken('')
    globalThis.fetch = originalFetch
  }

  assert.equal(invalidations, 1)
  assert.equal(calls[1]?.headers.get('X-SynapS3-CSRF'), null)
})

test('object upload 401 notifies auth invalidation and clears csrf token', async () => {
  const restore = installFakeXMLHttpRequest()
  const originalFetch = globalThis.fetch
  const file = new File(['payload'], 'expired.bin')
  const calls: Array<{ headers: Headers }> = []
  let invalidations = 0
  const removeListener = addAuthInvalidationListener(() => {
    invalidations++
  })
  globalThis.fetch = (async (_input, init) => {
    calls.push({ headers: new Headers(init?.headers) })
    return new Response(JSON.stringify({ id: 1, name: 'bucket-a', owner_access_key: 'owner-a', status: 'ready' }), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    })
  }) as typeof fetch

  try {
    setAdminCSRFToken('csrf-test-token')
    const promise = api.uploadBucketObject('bucket-a', {
      key: 'expired.bin',
      file,
    })

    const xhr = FakeXMLHttpRequest.instances[0]
    assert.ok(xhr)
    xhr.load(401, JSON.stringify({ error: 'admin authentication required' }))

    await assert.rejects(promise, /admin authentication required/)
    await api.createBucket({ name: 'bucket-a', owner_access_key: 'owner-a' })
  } finally {
    removeListener()
    setAdminCSRFToken('')
    globalThis.fetch = originalFetch
    restore()
  }

  assert.equal(invalidations, 1)
  assert.equal(calls[0]?.headers.get('X-SynapS3-CSRF'), null)
})

test('logout preserves csrf token when server logout fails', async () => {
  const originalFetch = globalThis.fetch
  const calls: Array<{ headers: Headers; method?: string }> = []
  globalThis.fetch = (async (_input, init) => {
    calls.push({ headers: new Headers(init?.headers), method: init?.method })
    if (calls.length === 1) {
      return new Response(JSON.stringify({ error: 'admin CSRF token required' }), {
        status: 403,
        headers: { 'Content-Type': 'application/json' },
      })
    }
    return new Response(JSON.stringify({ id: 1, name: 'bucket-a', owner_access_key: 'owner-a', status: 'ready' }), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    })
  }) as typeof fetch

  try {
    setAdminCSRFToken('csrf-test-token')
    await assert.rejects(() => api.logout(), /admin CSRF token required/)
    await api.createBucket({ name: 'bucket-a', owner_access_key: 'owner-a' })
  } finally {
    setAdminCSRFToken('')
    globalThis.fetch = originalFetch
  }

  assert.equal(calls[0]?.headers.get('X-SynapS3-CSRF'), 'csrf-test-token')
  assert.equal(calls[1]?.headers.get('X-SynapS3-CSRF'), 'csrf-test-token')
})

test('filecoin preflight sends csrf header and payload', async () => {
  const originalFetch = globalThis.fetch
  let requestedURL = ''
  let requestedMethod = ''
  let requestedHeaders = new Headers()
  let requestedBody: unknown
  globalThis.fetch = (async (input, init) => {
    requestedURL = input.toString()
    requestedMethod = init?.method ?? ''
    requestedHeaders = new Headers(init?.headers)
    requestedBody = JSON.parse(init?.body?.toString() ?? '{}') as unknown
    return new Response(
      JSON.stringify({
        status: 'ready',
        mode: 'draft',
        checked_at: '2026-05-16T12:00:00Z',
        checks: [],
      }),
      {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      }
    )
  }) as typeof fetch

  try {
    setAdminCSRFToken('csrf-test-token')
    await api.preflightFilecoin({
      filecoin: {
        network: 'calibration',
        default_copies: 2,
      },
    })
  } finally {
    setAdminCSRFToken('')
    globalThis.fetch = originalFetch
  }

  assert.equal(requestedURL, '/api/v1/filecoin/readiness/preflight')
  assert.equal(requestedMethod, 'POST')
  assert.equal(requestedHeaders.get('X-SynapS3-CSRF'), 'csrf-test-token')
  assert.equal(requestedHeaders.get('X-SynapS3-Settings-Write'), null)
  assert.deepEqual(requestedBody, {
    filecoin: {
      network: 'calibration',
      default_copies: 2,
    },
  })
})

test('settings validate sends csrf header and payload', async () => {
  const originalFetch = globalThis.fetch
  let requestedURL = ''
  let requestedMethod = ''
  let requestedHeaders = new Headers()
  let requestedBody: unknown
  globalThis.fetch = (async (input, init) => {
    requestedURL = input.toString()
    requestedMethod = init?.method ?? ''
    requestedHeaders = new Headers(init?.headers)
    requestedBody = JSON.parse(init?.body?.toString() ?? '{}') as unknown
    return new Response(JSON.stringify({ validation_errors: [] }), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    })
  }) as typeof fetch

  try {
    setAdminCSRFToken('csrf-test-token')
    await api.validateSettings({
      server: {
        port: ':8080',
      },
    })
  } finally {
    setAdminCSRFToken('')
    globalThis.fetch = originalFetch
  }

  assert.equal(requestedURL, '/api/v1/settings/validate')
  assert.equal(requestedMethod, 'POST')
  assert.equal(requestedHeaders.get('X-SynapS3-CSRF'), 'csrf-test-token')
  assert.equal(requestedHeaders.get('X-SynapS3-Settings-Write'), null)
  assert.deepEqual(requestedBody, {
    server: {
      port: ':8080',
    },
  })
})

test('data set storage health refresh sends csrf header', async () => {
  const originalFetch = globalThis.fetch
  let requestedURL = ''
  let requestedMethod = ''
  let requestedHeaders = new Headers()
  globalThis.fetch = (async (input, init) => {
    requestedURL = input.toString()
    requestedMethod = init?.method ?? ''
    requestedHeaders = new Headers(init?.headers)
    return new Response(JSON.stringify({ items: [], summary: {}, warnings: [], total: 0, limit: 100, offset: 0 }), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    })
  }) as typeof fetch

  try {
    setAdminCSRFToken('csrf-test-token')
    await api.refreshDataSetStorageHealth({ bucket: 'bucket-a' })
  } finally {
    setAdminCSRFToken('')
    globalThis.fetch = originalFetch
  }

  assert.equal(requestedURL, '/api/v1/observability/data-sets/refresh?bucket=bucket-a')
  assert.equal(requestedMethod, 'POST')
  assert.equal(requestedHeaders.get('X-SynapS3-CSRF'), 'csrf-test-token')
  assert.equal(requestedHeaders.get('X-SynapS3-Observability-Refresh'), null)
  assert.equal(requestedHeaders.get('X-SynapS3-Settings-Write'), null)
})

test('observability list APIs encode supported query parameters', async () => {
  const originalFetch = globalThis.fetch
  const requestedURLs: string[] = []
  globalThis.fetch = (async (input) => {
    requestedURLs.push(input.toString())
    return new Response(
      JSON.stringify({
        items: [],
        summary: { total: 0, available: 0, degraded: 0, unavailable: 0, unknown: 0 },
        summary_signal: { level: 'ok', freshness: { stale: false, warnings: [] } },
        total: 0,
        limit: 100,
        offset: 0,
      }),
      {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      }
    )
  }) as typeof fetch

  try {
    await api.getObservabilityProviders({
      status: 'degraded',
      provider_id: '101',
      limit: 20,
      offset: 40,
    })
    await api.getObservabilityDataSets({
      status: 'available',
      provider_id: '202',
      bucket: 'bucket-a',
      limit: 50,
      offset: 100,
    })
    await api.getObservabilityDataSets({
      bucket_id: 3,
    })
  } finally {
    globalThis.fetch = originalFetch
  }

  assert.deepEqual(requestedURLs, [
    '/api/v1/observability/providers?status=degraded&provider_id=101&limit=20&offset=40',
    '/api/v1/observability/data-sets?status=available&provider_id=202&bucket=bucket-a&limit=50&offset=100',
    '/api/v1/observability/data-sets?bucket_id=3',
  ])
})

test('observability list APIs omit query string when params are empty', async () => {
  const originalFetch = globalThis.fetch
  const requestedURLs: string[] = []
  globalThis.fetch = (async (input) => {
    requestedURLs.push(input.toString())
    return new Response(
      JSON.stringify({
        items: [],
        summary: { total: 0, available: 0, degraded: 0, unavailable: 0, unknown: 0 },
        summary_signal: { level: 'ok', freshness: { stale: false, warnings: [] } },
        total: 0,
        limit: 100,
        offset: 0,
      }),
      {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      }
    )
  }) as typeof fetch

  try {
    await api.getObservabilityProviders()
    await api.getObservabilityDataSets()
  } finally {
    globalThis.fetch = originalFetch
  }

  assert.deepEqual(requestedURLs, ['/api/v1/observability/providers', '/api/v1/observability/data-sets'])
})

test('provider upload speed test posts to the selected provider with CSRF', async () => {
  const originalFetch = globalThis.fetch
  let url = ''
  let method = ''
  let csrf = ''
  globalThis.fetch = (async (input, init) => {
    url = input.toString()
    method = init?.method ?? ''
    csrf = new Headers(init?.headers).get('X-SynapS3-CSRF') ?? ''
    return new Response(JSON.stringify({ task_id: 42, state: 'testing' }), {
      status: 202,
      headers: { 'Content-Type': 'application/json' },
    })
  }) as typeof fetch
  try {
    setAdminCSRFToken('speed-csrf')
    const result = await api.testProviderUploadSpeed('101')
    assert.deepEqual(result, { task_id: 42, state: 'testing' })
  } finally {
    setAdminCSRFToken('')
    globalThis.fetch = originalFetch
  }
  assert.equal(url, '/api/v1/observability/providers/101/upload-speed-test')
  assert.equal(method, 'POST')
  assert.equal(csrf, 'speed-csrf')
})

test('provider tier refresh posts once and reports both lists', async () => {
  const originalFetch = globalThis.fetch
  let url = ''
  let method = ''
  let csrf = ''
  const response = {
    approved_result: { success: true, attempted_at: '2026-09-25T10:00:00Z', checked_at: '2026-09-25T10:00:00Z' },
    endorsed_result: {
      success: false,
      attempted_at: '2026-09-25T10:00:00Z',
      error: 'Could not refresh endorsed providers',
    },
  }
  globalThis.fetch = (async (input, init) => {
    url = input.toString()
    method = init?.method ?? ''
    csrf = new Headers(init?.headers).get('X-SynapS3-CSRF') ?? ''
    return new Response(JSON.stringify(response), { status: 200, headers: { 'Content-Type': 'application/json' } })
  }) as typeof fetch
  try {
    setAdminCSRFToken('tier-csrf')
    assert.deepEqual(await api.refreshProviderTiers(), response)
  } finally {
    setAdminCSRFToken('')
    globalThis.fetch = originalFetch
  }
  assert.equal(url, '/api/v1/observability/provider-tiers/refresh')
  assert.equal(method, 'POST')
  assert.equal(csrf, 'tier-csrf')
})

test('object download URL encodes bucket name and object key', () => {
  assert.equal(
    api.getObjectDownloadUrl('bucket-a', 'reports/April summary.txt'),
    '/api/v1/buckets/bucket-a/objects/download?key=reports%2FApril%20summary.txt'
  )
})

test('bucket object listing sends folder browser query parameters', async () => {
  const originalFetch = globalThis.fetch
  let requestedURL = ''
  globalThis.fetch = (async (input) => {
    requestedURL = input.toString()
    return new Response(JSON.stringify({ folders: [], objects: [], has_more: false }), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    })
  }) as typeof fetch

  try {
    await api.getBucketObjects('bucket-a', {
      prefix: 'reports/',
      delimiter: '/',
      after: 'reports/2026/a.txt',
      limit: 50,
    })
  } finally {
    globalThis.fetch = originalFetch
  }

  assert.equal(
    requestedURL,
    '/api/v1/buckets/bucket-a/objects?prefix=reports%2F&delimiter=%2F&after=reports%2F2026%2Fa.txt&limit=50'
  )
})

test('bucket storage risk versions sends independent marker parameters', async () => {
  const originalFetch = globalThis.fetch
  let requestedURL = ''
  globalThis.fetch = (async (input) => {
    requestedURL = input.toString()
    return new Response(JSON.stringify({ versions: [], has_more: false }), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    })
  }) as typeof fetch

  try {
    await api.getBucketStorageRiskVersions('bucket-a', {
      prefix: ' reports/ ',
      local_data_set_id: 42,
      key_marker: ' reports/a.txt ',
      version_marker: '01JMARKER',
      created_at_marker: '2026-05-24T12:00:00.123456789Z',
      stale_before: '2026-05-24T11:59:00.123456789Z',
      limit: 50,
    })
  } finally {
    globalThis.fetch = originalFetch
  }

  assert.equal(
    requestedURL,
    '/api/v1/buckets/bucket-a/storage-health/affected-versions?prefix=+reports%2F+&local_data_set_id=42&key_marker=+reports%2Fa.txt+&version_marker=01JMARKER&created_at_marker=2026-05-24T12%3A00%3A00.123456789Z&stale_before=2026-05-24T11%3A59%3A00.123456789Z&limit=50'
  )
})

test('object upload uses XHR with csrf header and upload progress', async () => {
  const restore = installFakeXMLHttpRequest()
  const file = new File(['payload'], 'report summary.txt', { type: 'text/plain' })
  const progress: Array<{ loaded: number; total: number; percent: number }> = []

  try {
    setAdminCSRFToken('csrf-test-token')
    const promise = api.uploadBucketObject('bucket a', {
      key: 'reports/report summary.txt',
      file,
      onProgress: (next) => progress.push(next),
    })

    const xhr = FakeXMLHttpRequest.instances[0]
    assert.ok(xhr)
    assert.equal(xhr.method, 'POST')
    assert.equal(xhr.url, '/api/v1/buckets/bucket%20a/objects/upload?key=reports%2Freport%20summary.txt')
    assert.equal(xhr.withCredentials, true)
    assert.equal(xhr.headers.get('X-SynapS3-CSRF'), 'csrf-test-token')
    assert.equal(xhr.headers.get('X-SynapS3-Settings-Write'), null)
    assert.equal(xhr.headers.get('Content-Type'), 'text/plain')
    assert.equal(xhr.timeout, 60 * 60 * 1000)
    assert.equal(xhr.body, file)

    xhr.upload.onprogress?.({ lengthComputable: true, loaded: 6, total: 12 } as ProgressEvent)
    xhr.load(
      200,
      JSON.stringify({
        key: 'reports/report summary.txt',
        version_id: 'version-1',
        etag: '"etag-1"',
        size: 12,
        content_type: 'text/plain',
      })
    )

    assert.deepEqual(await promise, {
      key: 'reports/report summary.txt',
      version_id: 'version-1',
      etag: '"etag-1"',
      size: 12,
      content_type: 'text/plain',
    })
    assert.deepEqual(progress, [{ loaded: 6, total: 12, percent: 50 }])
  } finally {
    setAdminCSRFToken('')
    restore()
  }
})

test('object upload surfaces timeout errors', async () => {
  const restore = installFakeXMLHttpRequest()
  const file = new File(['payload'], 'slow.bin')

  try {
    const promise = api.uploadBucketObject('bucket-a', {
      key: 'slow.bin',
      file,
    })

    const xhr = FakeXMLHttpRequest.instances[0]
    assert.ok(xhr)
    assert.equal(typeof xhr.ontimeout, 'function')
    xhr.ontimeout?.()

    await assert.rejects(promise, /Upload timed out/)
  } finally {
    restore()
  }
})

test('object upload surfaces JSON error responses', async () => {
  const restore = installFakeXMLHttpRequest()
  const file = new File(['payload'], 'large.bin')

  try {
    const promise = api.uploadBucketObject('bucket-a', {
      key: 'large.bin',
      file,
      onProgress: () => {},
    })

    const xhr = FakeXMLHttpRequest.instances[0]
    assert.ok(xhr)
    xhr.load(507, JSON.stringify({ error: 'cache capacity exceeded' }))

    await assert.rejects(promise, /cache capacity exceeded/)
  } finally {
    restore()
  }
})

test('object upload rejects a file above the size limit before XHR', async () => {
  const restore = installFakeXMLHttpRequest()

  try {
    const hugeFile = new File(['x'], 'huge.bin')
    Object.defineProperty(hugeFile, 'size', { value: maxFOCUploadSize + 1 })
    await assert.rejects(
      api.uploadBucketObject('bucket-a', {
        key: 'huge.bin',
        file: hugeFile,
      }),
      { message: `File too large. Choose a file no larger than ${maxFOCUploadSize} bytes.` }
    )
    const bucketLimit = maxFOCUploadSize - 1_048_576
    const aboveBucketLimit = new File(['x'], 'above-bucket-limit.bin')
    Object.defineProperty(aboveBucketLimit, 'size', { value: bucketLimit + 1 })
    const aboveBucketLimitUpload = api.uploadBucketObject('bucket-a', {
      key: 'above-bucket-limit.bin',
      file: aboveBucketLimit,
      maxObjectSize: bucketLimit,
    })
    assert.equal(FakeXMLHttpRequest.instances.length, 0)
    await assert.rejects(aboveBucketLimitUpload, {
      message: `File too large. Choose a file no larger than ${bucketLimit} bytes.`,
    })

    assert.equal(validateFOCUploadSize(0), null)
    assert.equal(validateFOCUploadSize(bucketLimit, bucketLimit), null)
    assert.equal(FakeXMLHttpRequest.instances.length, 0)
  } finally {
    restore()
  }
})

test('upload size rejections hide server errors and distinguish bucket limits from proxy limits', async () => {
  const restore = installFakeXMLHttpRequest()
  const file = new File(['payload'], 'large.bin')
  const maxObjectSize = maxFOCUploadSize - 1_048_576
  try {
    for (const [body, message] of [
      [
        JSON.stringify({ error: 'EntityTooLarge: writing cache file: internal details' }),
        `File too large. Choose a file no larger than ${maxObjectSize} bytes.`,
      ],
      ['<html>Request too large</html>', 'File too large. Choose a smaller file.'],
    ] as const) {
      const upload = api.uploadBucketObject('bucket-a', { key: file.name, file, maxObjectSize })
      const xhr = FakeXMLHttpRequest.instances.pop()
      assert.ok(xhr)
      xhr.load(413, body)
      await assert.rejects(
        upload,
        (error) => error instanceof APIError && error.status === 413 && error.message === message
      )
    }
  } finally {
    restore()
  }
})

test('task list and statistics select work or history explicitly', async () => {
  const originalFetch = globalThis.fetch
  const requests: string[] = []
  globalThis.fetch = (async (input) => {
    requests.push(String(input))
    return new Response(JSON.stringify({ tasks: [] }))
  }) as typeof fetch
  try {
    await api.getTasks({})
    await api.getTasks({ scope: 'history', type: 'storage_store', status: 'completed', cursor: 143, limit: 20 })
    await api.getTaskStats()
    await api.getTaskStats('history')
  } finally {
    globalThis.fetch = originalFetch
  }
  assert.deepEqual(requests, [
    '/api/v1/tasks?scope=work',
    '/api/v1/tasks?scope=history&type=storage_store&status=completed&limit=20&cursor=143',
    '/api/v1/tasks/stats?scope=work',
    '/api/v1/tasks/stats?scope=history',
  ])
})

for (const operation of ['getAuthSession', 'refreshAuthSession'] as const) {
  for (const status of [200, 401]) {
    test(`${operation} ignores a previous login's delayed ${status} response`, async () => {
      const originalFetch = globalThis.fetch
      const delayed = Promise.withResolvers<Response>()
      const controller = new AbortController()
      let signal: AbortSignal | null | undefined
      let writeToken: string | null = null
      let invalidations = 0
      const unsubscribe = addAuthInvalidationListener(() => invalidations++)
      const newSession = {
        username: 'admin',
        csrf_token: 'new-csrf',
        expires_at: '2030-01-01T00:00:00Z',
        refresh_after: '2029-01-01T00:00:00Z',
      }
      globalThis.fetch = (async (input, init) => {
        const url = String(input)
        if (url.endsWith('/auth/session') || url.endsWith('/auth/refresh')) {
          signal = init?.signal
          return delayed.promise
        }
        if (url.endsWith('/auth/login')) return new Response(JSON.stringify(newSession))
        writeToken = new Headers(init?.headers).get('X-SynapS3-CSRF')
        return new Response(JSON.stringify({}))
      }) as typeof fetch
      try {
        setAdminCSRFToken('old-csrf')
        const previous = api[operation]({ signal: controller.signal })
        const rejected = assert.rejects(previous, { name: 'AbortError' })
        await api.login({ username: 'admin', password: 'new-password' })
        delayed.resolve(new Response(JSON.stringify({ ...newSession, csrf_token: 'old-response' }), { status }))
        await rejected
        await api.createBucket({ name: 'bucket', owner_access_key: 'owner' })
        assert.equal(signal, controller.signal)
        assert.equal(writeToken, 'new-csrf')
        assert.equal(invalidations, 0)
      } finally {
        unsubscribe()
        setAdminCSRFToken('')
        globalThis.fetch = originalFetch
      }
    })
  }
}

for (const status of [200, 401, 503]) {
  test(`logout requires 204 and preserves authentication after ${status}`, async () => {
    const originalFetch = globalThis.fetch
    let token: string | null = null
    let invalidations = 0
    const unsubscribe = addAuthInvalidationListener(() => invalidations++)
    globalThis.fetch = (async (input, init) => {
      if (String(input).endsWith('/auth/logout'))
        return new Response(JSON.stringify({ error: 'Sign out unavailable' }), { status })
      token = new Headers(init?.headers).get('X-SynapS3-CSRF')
      return new Response(JSON.stringify({}))
    }) as typeof fetch
    try {
      setAdminCSRFToken('retained-token')
      await assert.rejects(api.logout())
      await api.createBucket({ name: 'bucket', owner_access_key: 'owner' })
      assert.equal(token, 'retained-token')
      assert.equal(invalidations, 0)
    } finally {
      unsubscribe()
      setAdminCSRFToken('')
      globalThis.fetch = originalFetch
    }
  })
}
