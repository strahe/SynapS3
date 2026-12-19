import assert from 'node:assert/strict'
import { test } from 'node:test'
import { bucketEncryptionChoice } from '../src/lib/bucket-encryption.ts'

test('the create dialog has no encryption choice until the running default is known', () => {
  assert.equal(bucketEncryptionChoice(null, undefined), undefined)
  assert.equal(bucketEncryptionChoice(null, true), true)
  assert.equal(bucketEncryptionChoice(null, false), false)
  assert.equal(bucketEncryptionChoice(false, true), false)
})
