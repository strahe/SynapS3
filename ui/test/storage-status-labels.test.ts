import assert from 'node:assert/strict'
import { test } from 'vitest'

import { objectStateLabel, replicaLabel, transferMethodLabel } from '../src/lib/storage-status-labels'

test('object state labels describe the derived storage position in user-facing terms', () => {
  assert.equal(objectStateLabel('cached', 'uploading'), 'Stored in cache')
  assert.equal(objectStateLabel('uploading', 'uploading'), 'Uploading')
  assert.equal(objectStateLabel('uploading', 'uploading', 56), 'Uploading to Filecoin 56%')
  assert.equal(objectStateLabel('committing', 'syncing'), 'Submitting to Filecoin')
  assert.equal(objectStateLabel('replicating', 'syncing'), 'Syncing replicas')
  assert.equal(objectStateLabel('stored', 'success'), 'Stored on Filecoin')
  assert.equal(objectStateLabel('empty', 'success'), 'Empty object')
  assert.equal(objectStateLabel('failed', 'warning'), 'Needs attention')
})

test('unavailable versions do not show an old upload state or hide pending confirmation', () => {
  assert.equal(objectStateLabel('cached', 'unavailable'), 'Unavailable')
  assert.equal(objectStateLabel('uploading', 'unavailable', 56), 'Unavailable')
  assert.equal(objectStateLabel('failed', 'unavailable'), 'Unavailable')
  assert.equal(objectStateLabel('committing', 'unavailable'), 'Submitting to Filecoin')
})

test('replica and transfer labels hide zero-based storage internals', () => {
  assert.equal(replicaLabel(0), 'Replica 1')
  assert.equal(replicaLabel(1), 'Replica 2')
  assert.equal(transferMethodLabel('ingress'), 'Ingress upload')
  assert.equal(transferMethodLabel('peer_pull'), 'Peer sync')
  assert.equal(transferMethodLabel('cache_restore'), 'From local cache')
})
