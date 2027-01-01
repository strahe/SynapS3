import assert from 'node:assert/strict'
import { test } from 'vitest'

import type { DataSetStorageHealthInfo } from '../src/api/client'
import {
  dataSetNeedsStorageRiskReview,
  dataSetStorageImpactLabel,
  dataSetStorageImpactTone,
} from '../src/lib/bucket-storage-risk'

function health(status: DataSetStorageHealthInfo['status']): DataSetStorageHealthInfo {
  return { status, stale: false, reason_codes: [] }
}

const current = {
  status: 'ready',
  current_version_count: 1,
  referenced_version_count: 2,
  storage_health: health('available'),
}
const retained = { ...current, current_version_count: 0 }
const failed = { ...current, status: 'failed', storage_health: health('unavailable') }
const failedRetained = { ...failed, current_version_count: 0 }
const unused = { ...failedRetained, referenced_version_count: 0 }
const draining = { ...retained, status: 'draining', referenced_version_count: 0 }
const retired = { ...draining, status: 'retired' }

test('data set risk action is shown only for storage attention states', () => {
  assert.equal(dataSetNeedsStorageRiskReview(current), false)
  assert.equal(dataSetNeedsStorageRiskReview({ ...current, storage_health: undefined }), true)
  assert.equal(
    dataSetNeedsStorageRiskReview({ ...current, storage_health: { ...current.storage_health, stale: true } }),
    true
  )
  assert.equal(dataSetNeedsStorageRiskReview({ ...current, storage_health: health('degraded') }), true)
  assert.equal(dataSetNeedsStorageRiskReview({ ...current, status: 'draining' }), false)
  assert.equal(dataSetNeedsStorageRiskReview({ ...current, status: 'failed' }), true)
  assert.equal(dataSetNeedsStorageRiskReview(unused), false)
})

test('data set storage impact labels distinguish healthy, attention, and cleanup states', () => {
  assert.equal(dataSetStorageImpactLabel(current), 'Used by current versions')
  assert.equal(dataSetStorageImpactLabel(retained), 'Used by retained versions')
  assert.equal(dataSetStorageImpactLabel(failed), 'Affects current versions')
  assert.equal(dataSetStorageImpactLabel(failedRetained), 'Affects retained versions')
  assert.equal(dataSetStorageImpactLabel(unused), 'No versions used')
  assert.equal(dataSetStorageImpactLabel(draining), 'Cleanup/retired')
  assert.equal(dataSetStorageImpactLabel(retired), 'Cleanup/retired')
})

test('data set storage impact tone highlights only retained versions needing review', () => {
  assert.equal(dataSetStorageImpactTone(current), 'neutral')
  assert.equal(dataSetStorageImpactTone(retained), 'neutral')
  assert.equal(dataSetStorageImpactTone(failed), 'danger')
  assert.equal(dataSetStorageImpactTone(failedRetained), 'warning')
  assert.equal(dataSetStorageImpactTone(unused), 'neutral')
  assert.equal(dataSetStorageImpactTone(retired), 'info')
  assert.equal(dataSetStorageImpactTone(draining), 'info')
})
