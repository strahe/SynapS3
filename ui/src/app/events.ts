import type { QueryClient } from '@tanstack/svelte-query'
import { applyProviderIdentityEventData } from '@/lib/provider-identity-events'
import { applyUploadProgressEventData, applyUploadStateChangedEventData } from '@/lib/upload-progress-events'
import { applyWalletOperationEventData } from '@/lib/wallet-operation-events'
import { invalidate } from '@/queries'

export function subscribeToEvents(client: QueryClient) {
  const events = new EventSource('/api/v1/events')
  let pending: ReturnType<typeof setTimeout> | undefined
  let refreshed = 0

  function refreshCatalog() {
    refreshed = Date.now()
    pending = undefined
    invalidate(
      client,
      'observabilityProviders',
      'uploadSpeedSummary',
      'replacement-providers',
      'bucket',
      'objectProvenance',
      'tasks',
      'task',
      'taskEvents',
      'taskSubjectInfo',
      'commitBatch',
      'commitBatches'
    )
  }

  events.addEventListener('provider_catalog_updated', () => {
    if (pending) return
    const delay = refreshed + 1000 - Date.now()
    if (delay <= 0) refreshCatalog()
    else pending = setTimeout(refreshCatalog, delay)
  })
  events.addEventListener('provider_identity_updated', (event) => applyProviderIdentityEventData(client, event.data))
  events.addEventListener('upload_progress_updated', (event) => applyUploadProgressEventData(client, event.data))
  events.addEventListener('upload_state_changed', (event) => applyUploadStateChangedEventData(client, event.data))
  events.addEventListener('wallet_operation_updated', (event) => applyWalletOperationEventData(client, event.data))

  return () => {
    events.close()
    clearTimeout(pending)
  }
}
