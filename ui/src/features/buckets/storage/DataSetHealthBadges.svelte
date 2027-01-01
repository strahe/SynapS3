<script lang="ts" module>
  import type { DataSetStorageHealthInfo } from '@/api/client'
  import { dataSetStorageHealthDetailParts } from '@/lib/data-set-storage-health'

  export function dataSetHealthDetails(status: string, health?: DataSetStorageHealthInfo) {
    return dataSetStorageHealthDetailParts({
      status,
      storage_health: health?.last_error ? { ...health, last_error: undefined } : health,
    }).join(' · ')
  }
</script>

<script lang="ts">
  import { observabilityStatusLabel, observabilityStatusTone } from '@/lib/storage-topology'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'

  let { health }: { health?: DataSetStorageHealthInfo } = $props()
  const status = $derived(health?.status ?? 'unknown')
</script>

<StatusBadge tone={observabilityStatusTone(status)}>{observabilityStatusLabel(status)}</StatusBadge>
{#if health?.stale}
  <StatusBadge tone="warning">Stale</StatusBadge>
{/if}
{#if health?.last_error && (status === 'unknown' || status === 'unavailable')}
  <CopyableValue label="Storage health error" value={health.last_error} displayValue="Last error" />
{/if}
