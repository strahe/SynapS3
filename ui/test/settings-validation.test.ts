import assert from 'node:assert/strict'
import { test } from 'vitest'

import type { SettingsFieldError } from '../src/api/client'
import { activeSettingsValidationErrors, settingsValidationKey } from '../src/lib/settings-validation'
import { baseConfig } from './fixtures'

test('settings validation draft errors replace matching base errors', () => {
  const baseErrors: SettingsFieldError[] = [{ field: 'server.port', message: 'port must be between 1 and 65535' }]
  const payloadKey = settingsValidationKey(true, baseConfig(), { server: { port: ':8080' } })

  assert.ok(payloadKey)
  const errors = activeSettingsValidationErrors(baseErrors, { payloadKey, validation_errors: [] }, payloadKey)

  assert.deepEqual(errors, [])
})

test('settings validation ignores stale draft errors', () => {
  const baseErrors: SettingsFieldError[] = [{ field: 'server.port', message: 'port must be between 1 and 65535' }]
  const stalePayloadKey = settingsValidationKey(true, baseConfig(), { server: { port: ':8080' } })
  const currentPayloadKey = settingsValidationKey(true, baseConfig(), { server: { port: ':80801' } })

  assert.ok(stalePayloadKey)
  const errors = activeSettingsValidationErrors(
    baseErrors,
    {
      payloadKey: stalePayloadKey,
      validation_errors: [{ field: 'server.max_requests', message: 'must not exceed server.max_connections' }],
    },
    currentPayloadKey
  )

  assert.deepEqual(errors, baseErrors)
})

test('settings validation needs a writable edit and follows server values that affect the draft', () => {
  const form = baseConfig()
  const payload = { server: { max_requests: 1024 } }
  assert.equal(settingsValidationKey(true, form, {}), null)
  assert.equal(settingsValidationKey(true, form, null), null)
  assert.equal(settingsValidationKey(false, form, payload), null)

  const original = settingsValidationKey(true, form, payload)
  assert.ok(original)
  form.server.max_connections = 512
  assert.notEqual(settingsValidationKey(true, form, payload), original)
})
