import type { Query, QueryClient } from '@tanstack/svelte-query'
import type { WalletOperation, WalletOperationsResponse } from '@/api/client'
import { refreshAfterEvent } from '@/lib/event-refresh'

export const maxWalletHistory = 100
const confirmedApprovals = new WeakMap<Query, number[]>()

export function refreshConfirmedApprovals(client: QueryClient, operations: readonly WalletOperation[]) {
  const confirmed = operations
    .filter((operation) => operation.type === 'approve' && operation.status === 'confirmed')
    .map((operation) => operation.id)
  if (!confirmed.length) return
  const readiness = client.getQueryCache().find({ queryKey: ['filecoinReadiness'] })
  if (!readiness) return

  const seen = confirmedApprovals.get(readiness) ?? []
  if (confirmed.every((id) => seen.includes(id))) return
  const recent = new Set([...confirmed, ...seen])
  confirmedApprovals.set(readiness, [...recent].slice(0, maxWalletHistory))
  refreshAfterEvent(client, readiness.queryKey)
}

interface WalletOperationEventPayload {
  topic?: string
  operation?: WalletOperation
}

export function applyWalletOperationEventData(queryClient: QueryClient, raw: string) {
  let payload: WalletOperationEventPayload
  try {
    payload = JSON.parse(raw) as WalletOperationEventPayload
  } catch {
    return
  }
  if (payload.topic !== 'wallet_operation_updated' || !payload.operation) return

  const operation = payload.operation
  for (const query of queryClient.getQueryCache().findAll({ queryKey: ['walletOperations'] })) {
    const limit = walletOperationsLimitFromKey(query.queryKey)
    queryClient.setQueryData<WalletOperationsResponse>(query.queryKey, (data) =>
      applyWalletOperationSnapshot(data, operation, limit)
    )
  }
  void queryClient.invalidateQueries({ queryKey: ['walletOperations'] })
  refreshAfterEvent(queryClient, ['wallet'])
  refreshConfirmedApprovals(queryClient, [operation])
}

function applyWalletOperationSnapshot(
  data: WalletOperationsResponse | undefined,
  operation: WalletOperation,
  limit: number | null
): WalletOperationsResponse {
  if (!data) return { operations: [operation] }

  const operations = data.operations.filter((item) => item.id !== operation.id)
  operations.push(operation)
  operations.sort((a, b) => Date.parse(b.created_at) - Date.parse(a.created_at) || b.id - a.id)
  return {
    ...data,
    operations: limit == null ? operations : operations.slice(0, limit),
  }
}

function walletOperationsLimitFromKey(queryKey: readonly unknown[]) {
  const raw = queryKey[1]
  return typeof raw === 'number' && Number.isFinite(raw) && raw > 0 ? raw : null
}
