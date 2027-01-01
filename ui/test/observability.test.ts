import assert from 'node:assert/strict'
import { test } from 'vitest'
import { copyHealthStatusTone } from '../src/lib/copy-health'
import { freshnessLabel, observabilityStatusTone } from '../src/lib/observability'

test('freshness distinguishes missing observations, stale state and the last check', () => {
  const last_checked_at = new Date(Date.now() - 90 * 60_000).toISOString()
  assert.equal(freshnessLabel({ stale: false, warnings: [] }), 'No state recorded')
  assert.equal(freshnessLabel({ stale: true, warnings: ['no_state_recorded'], last_checked_at }), 'No state recorded')
  assert.equal(freshnessLabel({ stale: true, warnings: [] }), 'Stale')
  assert.equal(freshnessLabel({ stale: true, warnings: ['stale_state'], last_checked_at }), 'Stale · 1h ago')
  assert.equal(freshnessLabel({ stale: false, warnings: [], last_checked_at }), '1h ago')
})

test('staleness changes the tone only for an available replica', () => {
  for (const [status, tone] of [
    ['available', 'success'],
    ['degraded', 'warning'],
    ['unavailable', 'danger'],
    ['unknown', 'neutral'],
  ] as const) {
    assert.equal(observabilityStatusTone(status), tone)
    assert.equal(copyHealthStatusTone({ status, stale: false }), tone)
    assert.equal(copyHealthStatusTone({ status, stale: true }), status === 'available' ? 'warning' : tone)
  }
})
