import assert from 'node:assert/strict'
import { test } from 'vitest'

import {
  bucketStorageHealthAffectedVersionsLabel,
  bucketStorageHealthLabel,
  bucketStorageHealthObservationLabel,
  bucketStorageHealthStatusTone,
} from '../src/lib/bucket-storage-health'
import { bucketHealth as health } from './fixtures'

test('bucket storage health affected versions shows unknown on query failure', () => {
  assert.equal(
    bucketStorageHealthAffectedVersionsLabel(
      health({
        status: 'unknown',
        last_error: 'storage health query failed',
      })
    ),
    'Unknown'
  )
})

test('bucket storage health labels query failure as not verified', () => {
  const failed = health({
    status: 'unknown',
    last_error: 'storage health query failed',
  })

  assert.equal(bucketStorageHealthLabel(failed), 'Not verified')
  assert.equal(bucketStorageHealthObservationLabel(failed), 'Not verified')
})

test('bucket storage health labels stale available observations as needing refresh', () => {
  assert.equal(bucketStorageHealthLabel(health({ stale: true })), 'Needs refresh')
})

test('bucket storage health observation keeps stale priority over unknown', () => {
  assert.equal(bucketStorageHealthObservationLabel(health({ status: 'unknown', stale: true })), 'Stale')
})

test('bucket storage health stale freshness uses warning tone', () => {
  assert.equal(bucketStorageHealthStatusTone(health({ status: 'unknown', stale: true })), 'warning')
})
