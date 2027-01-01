import type { ObservabilityProviderObservation, ObservabilitySignal } from '@/api/client'
import { storageHealthReasonLabel } from '@/lib/data-set-storage-health'
import {
  observabilityStatusOptions,
  type StorageTopologyDetailTarget,
  type StorageTopologyFilters,
  storageTopologyAllFilterValue,
} from '@/lib/storage-topology'
import {
  hasStorageTopologySelectionSearch,
  nonNegativeStorageTopologySearchInteger,
  type StorageTopologySearchParams,
  nonEmptyStorageTopologySearchString as searchText,
  storageTopologySearchBoolean,
} from '@/lib/storage-topology-search'
import { timeAgo } from '@/lib/utils'

export const tabs = [
  { value: 'topology', label: 'Topology' },
  { value: 'providers', label: 'Providers' },
  { value: 'data-sets', label: 'Data sets' },
] as const

export function checkedLabel({ freshness, status, last_error }: ObservabilitySignal) {
  if (!freshness.last_checked_at || freshness.warnings.includes('no_state_recorded')) {
    return last_error ? 'No previous result' : 'Not checked yet'
  }
  const label = last_error && status === 'available' ? 'Last successful check' : 'Checked'
  return `${label} ${timeAgo(freshness.last_checked_at)}`
}

export function signalReasons(signal?: ObservabilitySignal) {
  if (!signal) return []
  const reasons = new Set(signal.reason_codes.map(storageHealthReasonLabel))
  if (signal.last_error && !reasons.size) reasons.add('Latest health check failed')
  if (signal.freshness.stale) reasons.add('Health information is out of date')
  return [...reasons]
}

export function readStorageSearch(params: Record<string, unknown>) {
  const status = observabilityStatusOptions.find((item) => item === params.status)
  return {
    tab: tabs.find((item) => item.value === params.tab)?.value ?? 'topology',
    status: status === 'all' ? undefined : status,
    provider: searchText(params.provider),
    bucket: searchText(params.bucket),
    show_retired: storageTopologySearchBoolean(params.show_retired),
    chain_data_set_id: searchText(params.chain_data_set_id),
    local_data_set_id: nonNegativeStorageTopologySearchInteger(params.local_data_set_id),
    selection_provider: searchText(params.selection_provider),
    selection_bucket: searchText(params.selection_bucket),
  }
}

export type StorageSearch = ReturnType<typeof readStorageSearch>

export function dataSetLookup(search: StorageTopologySearchParams) {
  if (!hasStorageTopologySelectionSearch(search)) return null
  return {
    providerID: search.selection_provider ?? search.provider,
    bucketName: search.selection_bucket ?? search.bucket,
    chainDataSetID: search.chain_data_set_id,
    localDataSetID: search.local_data_set_id,
  }
}

export function filterSearch(filters: StorageTopologyFilters) {
  return {
    status: filters.status === 'all' ? undefined : filters.status,
    provider: filters.provider === storageTopologyAllFilterValue ? undefined : filters.provider,
    bucket: filters.bucket === storageTopologyAllFilterValue ? undefined : filters.bucket,
    show_retired: filters.showRetired,
  }
}

export function mergeProviders(base: ObservabilityProviderObservation[], updates: ObservabilityProviderObservation[]) {
  if (!base.length) return updates
  if (!updates.length) return base
  const providers = new Map(base.map((item) => [item.facts.provider_id, item]))
  for (const item of updates) providers.set(item.facts.provider_id, item)
  return [...providers.values()]
}

export function targetKey(target: StorageTopologyDetailTarget) {
  switch (target.kind) {
    case 'provider':
      return `provider:${target.providerID}`
    case 'data-set':
      return `data-set:${target.dataSet.facts.local_data_set_id}`
    case 'bucket':
      return target.node.id
  }
}
