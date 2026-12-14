import assert from 'node:assert/strict'
import { test } from 'node:test'
import { initialBucketEncryption, requestedBucketEncryption } from '../src/lib/bucket-encryption.ts'

test('the create dialog starts from the running default and stays off without one', () => {
  assert.equal(initialBucketEncryption(true), true)
  assert.equal(initialBucketEncryption(false), false)
  assert.equal(initialBucketEncryption(undefined), false)
})

test('a bucket created before the running default is known leaves encryption to the server', () => {
  assert.equal(requestedBucketEncryption(null, undefined), undefined)
  assert.equal(requestedBucketEncryption(null, true), true)
  assert.equal(requestedBucketEncryption(false, true), false)
  assert.equal(requestedBucketEncryption(true, undefined), true)
})
