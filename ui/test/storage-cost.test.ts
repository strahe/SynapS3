import assert from 'node:assert/strict'
import test from 'node:test'

import { objectFeeRange } from '../src/lib/storage-cost.ts'

const fees = { add_pieces_per_piece: '3000', add_pieces_base: '6400' }

test('object fee range spans a full commit to an object committed alone', () => {
  assert.deepEqual(objectFeeRange(fees, 3, 32), { min: '9600', max: '28200' })
})

test('object fee range rounds the shared base fee up', () => {
  assert.deepEqual(objectFeeRange({ add_pieces_per_piece: '0', add_pieces_base: '10' }, 1, 3), { min: '4', max: '10' })
})

test('object fee range is unknown without both fees and a valid policy', () => {
  assert.equal(objectFeeRange({ add_pieces_per_piece: '3000' }, 3, 32), null)
  assert.equal(objectFeeRange({ ...fees, add_pieces_base: '' }, 3, 32), null)
  assert.equal(objectFeeRange(fees, 0, 32), null)
  assert.equal(objectFeeRange(fees, 3, 0), null)
})
