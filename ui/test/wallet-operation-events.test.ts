import assert from 'node:assert/strict'
import { QueryClient } from '@tanstack/svelte-query'
import { test } from 'vitest'

import type { WalletOperation, WalletOperationsResponse } from '../src/api/client'
import {
  applyWalletOperationEventData,
  maxWalletHistory,
  refreshConfirmedApprovals,
} from '../src/lib/wallet-operation-events'

function walletOperation(id: number, createdAt: string, overrides: Partial<WalletOperation> = {}): WalletOperation {
  return {
    id,
    type: 'fund',
    client_request_id: `request-${id}`,
    amount: '1',
    status: 'submitted',
    created_at: createdAt,
    updated_at: createdAt,
    ...overrides,
  }
}

test('wallet operation events preserve the selected operation count', () => {
  const qc = new QueryClient()
  const key = ['walletOperations', 2]
  qc.setQueryData<WalletOperationsResponse>(key, {
    operations: [walletOperation(2, '2026-05-06T00:02:00Z'), walletOperation(1, '2026-05-06T00:01:00Z')],
  })

  applyWalletOperationEventData(
    qc,
    JSON.stringify({
      topic: 'wallet_operation_updated',
      operation: walletOperation(3, '2026-05-06T00:03:00Z'),
    })
  )

  const data = qc.getQueryData<WalletOperationsResponse>(key)
  assert.deepEqual(
    data?.operations.map((operation) => operation.id),
    [3, 2]
  )
})

test('wallet operation events grow up to the selected operation count', () => {
  const qc = new QueryClient()
  const key = ['walletOperations', 10]
  qc.setQueryData<WalletOperationsResponse>(key, {
    operations: [
      walletOperation(3, '2026-05-06T00:03:00Z'),
      walletOperation(2, '2026-05-06T00:02:00Z'),
      walletOperation(1, '2026-05-06T00:01:00Z'),
    ],
  })

  applyWalletOperationEventData(
    qc,
    JSON.stringify({
      topic: 'wallet_operation_updated',
      operation: walletOperation(4, '2026-05-06T00:04:00Z'),
    })
  )

  const data = qc.getQueryData<WalletOperationsResponse>(key)
  assert.deepEqual(
    data?.operations.map((operation) => operation.id),
    [4, 3, 2, 1]
  )
})

test('confirmed approve events invalidate Filecoin readiness', () => {
  const qc = new QueryClient()
  const readinessKey = ['filecoinReadiness']
  qc.setQueryData(readinessKey, { status: 'blocked' })

  applyWalletOperationEventData(
    qc,
    JSON.stringify({
      topic: 'wallet_operation_updated',
      operation: walletOperation(1, '2026-06-22T00:00:00Z', {
        type: 'approve',
        amount: '0',
      }),
    })
  )
  assert.equal(qc.getQueryState(readinessKey)?.isInvalidated, false)

  applyWalletOperationEventData(
    qc,
    JSON.stringify({
      topic: 'wallet_operation_updated',
      operation: walletOperation(1, '2026-06-22T00:00:00Z', {
        type: 'approve',
        amount: '0',
        status: 'confirmed',
      }),
    })
  )
  assert.equal(qc.getQueryState(readinessKey)?.isInvalidated, true)
})

function approval(id: number) {
  return walletOperation(id, '2026-06-22T00:00:00Z', { type: 'approve', amount: '0', status: 'confirmed' })
}

test('approval events and history share operation IDs only for the lifetime of the readiness query', () => {
  const client = new QueryClient()
  const key = ['filecoinReadiness']
  const event = JSON.stringify({ topic: 'wallet_operation_updated', operation: approval(3) })
  client.setQueryData(key, { status: 'blocked' })
  refreshConfirmedApprovals(client, [approval(3), approval(1)])
  assert.equal(client.getQueryState(key)?.isInvalidated, true)

  client.setQueryData(key, { status: 'ready' })
  applyWalletOperationEventData(client, event)
  applyWalletOperationEventData(client, event)
  refreshConfirmedApprovals(client, [approval(1)])
  assert.equal(client.getQueryState(key)?.isInvalidated, false)

  refreshConfirmedApprovals(client, [approval(3), approval(2), approval(1)])
  assert.equal(client.getQueryState(key)?.isInvalidated, true)
  client.removeQueries({ queryKey: key })
  client.setQueryData(key, { status: 'blocked' })
  applyWalletOperationEventData(client, event)
  assert.equal(client.getQueryState(key)?.isInvalidated, true)
})

test('a new approval displacing the oldest in a full history does not cause a second refresh', () => {
  const client = new QueryClient()
  const key = ['filecoinReadiness']
  const history = Array.from({ length: maxWalletHistory }, (_, index) => approval(maxWalletHistory - index))
  client.setQueryData(key, { status: 'ready' })
  refreshConfirmedApprovals(client, history)
  client.setQueryData(key, { status: 'ready' })
  const latest = approval(maxWalletHistory + 1)
  applyWalletOperationEventData(client, JSON.stringify({ topic: 'wallet_operation_updated', operation: latest }))
  assert.equal(client.getQueryState(key)?.isInvalidated, true)
  client.setQueryData(key, { status: 'ready' })
  refreshConfirmedApprovals(client, [latest, ...history.slice(0, -1)])
  assert.equal(client.getQueryState(key)?.isInvalidated, false)
})
