import assert from 'node:assert/strict'
import { QueryClient, QueryObserver } from '@tanstack/svelte-query'
import { test } from 'vitest'

import type { ObjectListResponse, ObjectStatusDetail, UploadTransferProgress } from '../src/api/client'
import {
  applyUploadProgressEventData,
  applyUploadStateChangedEventData,
  withUploadProgress,
} from '../src/lib/upload-progress-events'

const progress: UploadTransferProgress = {
  scope: 'ingress_store',
  attempt: 1,
  uploaded_bytes: 4,
  total_bytes: 10,
  percent: 40,
  done: false,
  updated_at: '2026-05-06T00:00:00Z',
}

const uploading: ObjectStatusDetail = {
  version_id: 'v1',
  state: 'uploading',
  status: 'uploading',
  updated_at: progress.updated_at,
  progress,
}

const taskEvent = JSON.stringify({
  topic: 'upload_state_changed',
  task_id: 24,
  task_type: 'storage_store',
  subject_type: 'storage_copy',
  subject_key: '88',
  status: 'completed',
})

test.each(['cold', 'empty', 'previous copy'])('a first progress event survives a delayed %s list', async (cache) => {
  const client = new QueryClient()
  const queryKey = ['objects', 'photos', '', '/', '', 50]
  const row = {
    id: 1,
    key: 'photo.jpg',
    current_version_id: 'v1',
    size: 10,
    state: 'uploading',
    status: 'uploading',
    location: { cache: true, filecoin: false },
    content_type: 'image/jpeg',
    etag: 'etag',
    created_at: progress.updated_at,
    updated_at: progress.updated_at,
  } as const
  const page = { folders: [], objects: [row], has_more: false }
  if (cache === 'empty') client.setQueryData(queryKey, { ...page, objects: [] })
  if (cache === 'previous copy') {
    client.setQueryData(queryKey, { ...page, objects: [{ ...row, progress: { ...progress, attempt: 2 } }] })
  }
  const delayed = Promise.withResolvers<ObjectListResponse>()
  const read = client.fetchQuery({ queryKey, queryFn: withUploadProgress(() => delayed.promise) })
  const advanced = { ...progress, percent: 80, uploaded_bytes: 8 }
  for (const [bucket, percent] of [
    ['photos', 80],
    ['elsewhere', 90],
  ] as const) {
    applyUploadProgressEventData(
      client,
      JSON.stringify({
        topic: 'upload_progress_updated',
        task_id: 44,
        bucket_name: bucket,
        object_key: row.key,
        version_id: row.current_version_id,
        progress: { ...progress, percent, uploaded_bytes: percent / 10 },
      })
    )
  }
  delayed.resolve(page)
  assert.deepEqual((await read).objects[0]?.progress, advanced)
  const fresh = await client.fetchQuery({ queryKey, queryFn: withUploadProgress(async () => page) })
  assert.deepEqual(fresh, page)
})

test.each([true, false])(
  'keep progress that arrives during a read, including a first sample (had progress: %s)',
  async (hadProgress) => {
    const client = new QueryClient()
    const queryKey = ['objectStatusDetail', 'photos', 'v1']
    const data = { ...uploading, progress: hadProgress ? progress : undefined }
    client.setQueryData(queryKey, data)

    const read = async (snapshot: ObjectStatusDetail, event: UploadTransferProgress) => {
      const request = Promise.withResolvers<ObjectStatusDetail>()
      const response = client.fetchQuery({ queryKey, queryFn: withUploadProgress(() => request.promise) })
      applyUploadProgressEventData(
        client,
        JSON.stringify({
          topic: 'upload_progress_updated',
          bucket_name: 'photos',
          version_id: 'v1',
          progress: event,
        })
      )
      request.resolve(snapshot)
      return response
    }
    const advanced = { ...progress, percent: 80, uploaded_bytes: 8 }
    const latest = await read({ ...data, message: 'Receiving data' }, advanced)
    assert.deepEqual(latest.progress, advanced)
    assert.equal(latest.message, 'Receiving data')

    const finished = { ...progress, percent: 100, uploaded_bytes: 10, done: true }
    assert.deepEqual((await read(data, finished)).progress, finished)
    const stored: ObjectStatusDetail = { ...data, state: 'stored', status: 'success', progress: undefined }
    assert.deepEqual(await read(stored, { ...progress, attempt: 2 }), stored)
  }
)

test.each([1, 2])('a new task can reset ingress progress after attempt %i between reads', (attempt) => {
  const client = new QueryClient()
  const queryKey = ['objectStatusDetail', 'photos', 'v1']
  client.setQueryData(queryKey, uploading)
  const send = (task: number, attempt: number, percent: number, second: number) => {
    applyUploadProgressEventData(
      client,
      JSON.stringify({
        topic: 'upload_progress_updated',
        bucket_name: 'photos',
        version_id: 'v1',
        task_id: task,
        progress: {
          ...progress,
          attempt,
          total_bytes: 100,
          uploaded_bytes: percent,
          percent,
          updated_at: new Date(Date.parse(progress.updated_at) + second * 1000).toISOString(),
        },
      })
    )
    return client.getQueryData<ObjectStatusDetail>(queryKey)?.progress?.percent
  }

  assert.equal(send(42, attempt, 80, 1), 80)
  assert.equal(send(77, 1, 5, 5), 5)
  assert.equal(send(77, 1, 25, 6), 25)
  assert.equal(send(42, attempt, 90, 3), 25)
  assert.equal(send(77, 1, 15, 6), 25)
  assert.equal(send(89, 1, 2, 6), 2)
})

test.each(['event', 'snapshot', 'idle cache'])(
  'one read resolves a same-second handoff with a newer %s',
  async (source) => {
    const client = new QueryClient()
    const queryKey = ['objectStatusDetail', 'photos', 'v1']
    const previous = { ...progress, attempt: 2, uploaded_bytes: 8, percent: 80 }
    const current = { ...progress, uploaded_bytes: 1, percent: 10 }
    client.setQueryData(queryKey, { ...uploading, progress: previous })
    const emit = (task_id: number, progress: UploadTransferProgress) =>
      applyUploadProgressEventData(
        client,
        JSON.stringify({ topic: 'upload_progress_updated', bucket_name: 'photos', version_id: 'v1', task_id, progress })
      )
    const idle = source === 'idle cache'
    const event = source === 'snapshot' ? previous : current
    const snapshot = source === 'snapshot' ? current : previous
    if (source === 'event') emit(44, previous)
    const delayed = Promise.withResolvers<ObjectStatusDetail>()
    const fresh = Promise.withResolvers<ObjectStatusDetail>()
    const second = Promise.withResolvers<void>()
    let reads = 0
    const observer = new QueryObserver(client, {
      queryKey,
      staleTime: idle ? Infinity : 0,
      queryFn: withUploadProgress(() => {
        if (++reads === 1 && !idle) return delayed.promise
        second.resolve()
        return fresh.promise
      }),
    })
    const unsubscribe = observer.subscribe(() => {})

    try {
      emit(45, event)
      assert.deepEqual(client.getQueryData<ObjectStatusDetail>(queryKey)?.progress, event)
      if (!idle) delayed.resolve({ ...uploading, progress: snapshot })
      await second.promise
      assert.deepEqual(observer.getCurrentResult().data?.progress, event)
      fresh.resolve({ ...uploading, progress })
      await client.getQueryCache().find({ queryKey })?.promise
      assert.deepEqual(observer.getCurrentResult().data?.progress, progress)
      assert.equal(reads, idle ? 1 : 2)
    } finally {
      unsubscribe()
      client.clear()
    }
  }
)

test('a completed transfer can restart while the object is still uploading', () => {
  const client = new QueryClient()
  const queryKey = ['objectStatusDetail', 'photos', 'v1']
  const complete = { ...progress, percent: 100, uploaded_bytes: 10, done: true }
  client.setQueryData(queryKey, { ...uploading, progress: complete })
  const send = (attempt: number, updated_at: string) => {
    applyUploadProgressEventData(
      client,
      JSON.stringify({
        topic: 'upload_progress_updated',
        version_id: 'v1',
        bucket_name: 'photos',
        task_id: 31,
        progress: { ...progress, attempt, updated_at },
      })
    )
    return client.getQueryData<ObjectStatusDetail>(queryKey)?.progress
  }
  assert.deepEqual(send(1, '2026-05-06T00:00:01Z'), complete)
  assert.deepEqual(send(2, '2026-05-05T23:59:59Z'), complete)
  assert.deepEqual(send(2, '2026-05-06T00:00:02Z'), { ...progress, attempt: 2, updated_at: '2026-05-06T00:00:02Z' })
})

test.each([1, 2])('accept a new ingress copy starting at attempt one after attempt %i', async (attempt) => {
  const client = new QueryClient()
  const queryKey = ['objectStatusDetail', 'photos', 'v1']
  client.setQueryData(queryKey, { ...uploading, progress: { ...progress, attempt, percent: 80, uploaded_bytes: 8 } })
  const replacement = { ...uploading, progress: { ...progress, updated_at: '2026-05-06T00:00:03Z' } }
  const result = await client.fetchQuery({ queryKey, queryFn: withUploadProgress(async () => replacement) })
  assert.deepEqual(result.progress, replacement.progress)
})

test.each([true, false])('newer transfer progress wins across copies (event newer: %s)', async (eventIsNewer) => {
  const client = new QueryClient()
  const queryKey = ['objectStatusDetail', 'photos', 'v1']
  const previous = { ...progress, attempt: 2, percent: 90, uploaded_bytes: 9 }
  const next = { ...progress, updated_at: '2026-05-06T00:00:01Z' }
  client.setQueryData(queryKey, { ...uploading, progress: previous })
  const delayed = Promise.withResolvers<ObjectStatusDetail>()
  const result = client.fetchQuery({ queryKey, queryFn: withUploadProgress(() => delayed.promise) })
  applyUploadProgressEventData(
    client,
    JSON.stringify({
      topic: 'upload_progress_updated',
      version_id: 'v1',
      bucket_name: 'photos',
      task_id: eventIsNewer ? 2 : 1,
      progress: eventIsNewer ? next : previous,
    })
  )
  delayed.resolve({ ...uploading, progress: eventIsNewer ? previous : next })
  assert.deepEqual((await result).progress, next)
})

test.each([true, false])(
  'coalesce events during a task read and load the eventual history (cached: %s)',
  async (cached) => {
    const client = new QueryClient()
    const queryKey = ['tasks', 'history']
    if (cached) client.setQueryData(queryKey, 'previous')
    const reading = Promise.withResolvers<string>()
    let calls = 0
    let aborted = 0
    const history = new QueryObserver(client, {
      queryKey,
      queryFn: ({ signal }) => {
        signal.addEventListener('abort', () => aborted++)
        return ++calls === 1 ? reading.promise : Promise.resolve('confirmed')
      },
    })
    const complete = Promise.withResolvers<void>()
    const unsubscribe = history.subscribe(({ data }) => {
      if (data === 'confirmed') complete.resolve()
    })
    try {
      for (let i = 0; i < 6; i++) applyUploadStateChangedEventData(client, taskEvent)
      assert.equal(calls, 1)
      assert.equal(aborted, 0)
      reading.resolve('old')
      await complete.promise
      assert.equal(calls, 2)
    } finally {
      unsubscribe()
      client.clear()
    }
  }
)

test('an event cannot restart an abandoned task read', async () => {
  const client = new QueryClient()
  const queryKey = ['tasks', 'history']
  let calls = 0
  const reading = Promise.withResolvers<string>()
  const history = new QueryObserver(client, {
    queryKey,
    queryFn: () => {
      calls++
      return reading.promise
    },
  })
  const unsubscribe = history.subscribe(() => {})
  const done = client.getQueryCache().find({ queryKey })?.promise
  applyUploadStateChangedEventData(client, taskEvent)
  unsubscribe()
  reading.resolve('old')
  await done
  await Promise.resolve()
  assert.equal(calls, 1)
  assert.equal(client.getQueryState(queryKey)?.isInvalidated, true)
})

test('late ingress events leave failure details, completed versions and unrelated buckets untouched', () => {
  const client = new QueryClient()
  const key = ['objectStatusDetail', 'photos', 'v1']
  const unrelated = ['objectStatusDetail', 'other', 'v1']
  const detail: ObjectStatusDetail = {
    version_id: 'v1',
    state: 'uploading',
    status: 'uploading',
    updated_at: progress.updated_at,
  }
  client.setQueryData(unrelated, detail)
  const event = JSON.stringify({
    topic: 'upload_progress_updated',
    version_id: 'v1',
    bucket_name: 'photos',
    progress,
  })
  for (const outcome of [
    { ...detail, state: 'failed', status: 'warning', message: 'Needs attention' },
    { ...detail, state: 'stored', status: 'success' },
  ] satisfies ObjectStatusDetail[]) {
    client.setQueryData(key, outcome)
    applyUploadProgressEventData(client, event)
    assert.deepEqual(client.getQueryData(key), outcome)
  }
  client.setQueryData(key, detail)
  applyUploadProgressEventData(client, event)
  assert.deepEqual(client.getQueryData(key), { ...detail, progress })
  assert.deepEqual(client.getQueryData(unrelated), detail)
})

test('upload progress events patch object list cache by version id', () => {
  const qc = new QueryClient()
  qc.setQueryData(['tasks'], { items: [] })
  qc.setQueryData<ObjectListResponse>(['objects', 'photos', '', '/', '', 50], {
    folders: [],
    objects: [
      {
        id: 1,
        key: 'image.jpg',
        current_version_id: 'v1',
        size: 10,
        state: 'uploading',
        status: 'uploading',
        location: { cache: true, filecoin: false },
        content_type: 'image/jpeg',
        etag: 'etag',
        created_at: '2026-05-06T00:00:00Z',
        updated_at: '2026-05-06T00:00:00Z',
      },
    ],
    has_more: false,
  })

  applyUploadProgressEventData(
    qc,
    JSON.stringify({
      topic: 'upload_progress_updated',
      upload_id: 11,
      version_id: 'v1',
      bucket_name: 'photos',
      object_key: 'image.jpg',
      progress,
    })
  )

  const data = qc.getQueryData<ObjectListResponse>(['objects', 'photos', '', '/', '', 50])
  assert.equal(data?.objects[0]?.progress?.percent, 40)
  assert.equal(qc.getQueryCache().find({ queryKey: ['tasks'] })?.state.isInvalidated, false)
})

test('cache restore progress refreshes replica details without replacing ingress progress', () => {
  const qc = new QueryClient()
  const objectKey = ['objects', 'photos', '', '/', '', 50]
  const provenanceKey = ['objectProvenance', 'photos', 'v1']
  qc.setQueryData<ObjectListResponse>(objectKey, {
    folders: [],
    objects: [
      {
        id: 1,
        key: 'image.jpg',
        current_version_id: 'v1',
        size: 10,
        state: 'replicating',
        status: 'syncing',
        location: { cache: true, filecoin: true },
        content_type: 'image/jpeg',
        etag: 'etag',
        created_at: '2026-05-06T00:00:00Z',
        updated_at: '2026-05-06T00:00:00Z',
        progress,
      },
    ],
    has_more: false,
  })
  qc.setQueryData(provenanceKey, { version_id: 'v1' })
  applyUploadProgressEventData(
    qc,
    JSON.stringify({
      topic: 'upload_progress_updated',
      version_id: 'v1',
      bucket_name: 'photos',
      progress: { ...progress, scope: 'cache_restore_store', uploaded_bytes: 8, percent: 80 },
    })
  )
  assert.equal(qc.getQueryData<ObjectListResponse>(objectKey)?.objects[0]?.progress?.percent, 40)
  assert.equal(qc.getQueryCache().find({ queryKey: provenanceKey })?.state.isInvalidated, true)
})

test('upload progress events ignore stale attempts and late running updates', () => {
  const qc = new QueryClient()
  const key = ['objects', 'photos', '', '/', '', 50]
  qc.setQueryData<ObjectListResponse>(key, {
    folders: [],
    objects: [
      {
        id: 1,
        key: 'image.jpg',
        current_version_id: 'v1',
        size: 10,
        state: 'uploading',
        status: 'uploading',
        location: { cache: true, filecoin: false },
        content_type: 'image/jpeg',
        etag: 'etag',
        created_at: '2026-05-06T00:00:00Z',
        updated_at: '2026-05-06T00:00:00Z',
        progress: {
          ...progress,
          attempt: 2,
          uploaded_bytes: 10,
          percent: 100,
          done: true,
          updated_at: '2026-05-06T00:00:02Z',
        },
      },
    ],
    has_more: false,
  })

  applyUploadProgressEventData(
    qc,
    JSON.stringify({
      topic: 'upload_progress_updated',
      upload_id: 11,
      version_id: 'v1',
      progress: { ...progress, attempt: 1, uploaded_bytes: 10, percent: 100, updated_at: '2026-05-06T00:00:03Z' },
    })
  )

  let data = qc.getQueryData<ObjectListResponse>(key)
  assert.equal(data?.objects[0]?.progress?.attempt, 2)
  assert.equal(data?.objects[0]?.progress?.done, true)

  applyUploadProgressEventData(
    qc,
    JSON.stringify({
      topic: 'upload_progress_updated',
      upload_id: 11,
      version_id: 'v1',
      progress: {
        ...progress,
        attempt: 2,
        uploaded_bytes: 10,
        percent: 100,
        done: false,
        updated_at: '2026-05-06T00:00:03Z',
      },
    })
  )

  data = qc.getQueryData<ObjectListResponse>(key)
  assert.equal(data?.objects[0]?.progress?.done, true)
})

test('upload state changed events invalidate related cached queries', () => {
  const qc = new QueryClient()
  const key = ['objects', 'photos', '', '/', '', 50]
  qc.setQueryData<ObjectListResponse>(key, { folders: [], objects: [], has_more: false })

  applyUploadStateChangedEventData(
    qc,
    JSON.stringify({
      topic: 'upload_state_changed',
      upload_id: 11,
      version_id: 'v1',
      bucket_name: 'photos',
      object_key: 'image.jpg',
    })
  )

  const query = qc.getQueryCache().find({ queryKey: key })
  assert.equal(query?.state.isInvalidated, true)
})

test('upload state changed events without object identity invalidate upload views', () => {
  const qc = new QueryClient()
  const keys = [
    ['objects', 'photos'],
    ['objectVersions', 'photos', 'image.jpg'],
    ['objectStatusDetail', 'photos', 'v1'],
    ['objectProvenance', 'photos', 'v1'],
    ['tasks', 'work'],
    ['task', 12],
  ]
  for (const key of keys) qc.setQueryData(key, {})

  applyUploadStateChangedEventData(qc, JSON.stringify({ topic: 'upload_state_changed', task_id: 12 }))

  for (const key of keys) {
    assert.equal(qc.getQueryCache().find({ queryKey: key })?.state.isInvalidated, true)
  }
})
