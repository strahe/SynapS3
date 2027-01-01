import assert from 'node:assert/strict'
import { QueryClient, QueryObserver } from '@tanstack/svelte-query'
import { test } from 'vitest'
import type { DeletedObjectItem, ObjectListResponse } from '../src/api/client'
import { retirePreviousVersion, withObjectListConsistency } from '../src/lib/object-version-cache'

function deleted(key: string): DeletedObjectItem {
  return {
    key,
    delete_marker_version_id: 'marker-' + key,
    restore_version_id: 'source-' + key,
    restore_size: 5,
    restore_content_type: 'text/plain',
    restore_etag: 'etag',
    deleted_at: '2026-10-01T00:00:00Z',
  }
}

test('a partial Trash read only retires missing keys within its prefix and UTF-8 cursor range', async () => {
  const client = new QueryClient()
  const root = ['deletedObjects', 'photos', '', '', 50]
  const retained = ['archive/a', 'archive/\u{10001}', 'other/file'].map(deleted)
  const missing = deleted('archive/\uE000')
  const last = deleted('archive/\u{10000}')
  client.setQueryData(root, { objects: [retained[0], missing, ...retained.slice(1)], has_more: false })
  await client.fetchQuery({
    queryKey: ['deletedObjects', 'photos', 'archive/', 'archive/a', 1] as const,
    queryFn: withObjectListConsistency(async () => ({ objects: [last], has_more: true, next_marker: last.key })),
  })
  assert.deepEqual(client.getQueryData(root), { objects: retained, has_more: false })
})

test('a folder-only Objects page cannot retire nested files or unrelated Trash rows', async () => {
  const client = new QueryClient()
  const nested = ['objects', 'photos', 'archive/', '/', '', 50]
  const root = ['objects', 'photos', '', '/', 'a', 50]
  const trash = ['deletedObjects', 'photos', '', '', 50]
  const folder = { name: 'archive', prefix: 'archive/' }
  const file = { key: 'archive/report.txt', current_version_id: 'inside' }
  const empty = { objects: [], folders: [folder], has_more: false }
  const nestedPage = { objects: [file], folders: [], has_more: false }
  const deletedPage = { objects: [deleted('lost.txt')], has_more: false }
  client.setQueryData(root, { ...empty, objects: [{ key: 'report.txt', current_version_id: 'outside' }] })
  client.setQueryData(nested, nestedPage)
  client.setQueryData(trash, deletedPage)
  await client.fetchQuery({
    queryKey: ['objects', 'photos', '', '/', '', 50] as const,
    queryFn: withObjectListConsistency(async () => empty),
  })
  assert.deepEqual(client.getQueryData(root), empty)
  assert.deepEqual(client.getQueryData(nested), nestedPage)
  assert.deepEqual(client.getQueryData(trash), deletedPage)
})

test('upload receipts only restart a pending listing that can show the uploaded file', () => {
  const client = new QueryClient()
  const reads: AbortSignal[] = []
  const pending = Promise.withResolvers<ObjectListResponse>()
  const listing = new QueryObserver(client, {
    queryKey: ['objects', 'photos', '', '/', '', 50],
    queryFn: ({ signal }) => {
      reads.push(signal)
      return pending.promise
    },
  })
  const unsubscribe = listing.subscribe(() => {})
  try {
    for (const key of ['archive/first', 'archive/second', 'archive/third']) {
      retirePreviousVersion(client, 'photos', { key, version_id: key })
    }
    assert.equal(reads.length, 1)
    assert.equal(reads[0]?.aborted, false)
    retirePreviousVersion(client, 'photos', { key: 'first', version_id: 'new' })
    assert.equal(reads[0]?.aborted, true)
    assert.equal(reads.length, 2)
  } finally {
    unsubscribe()
    pending.resolve({ objects: [], folders: [], has_more: false })
    client.clear()
  }
})
