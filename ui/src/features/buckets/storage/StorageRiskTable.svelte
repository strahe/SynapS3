<script lang="ts">
  import { File01Icon, FingerPrintIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import type { BucketStorageRiskDataSet, BucketStorageRiskVersion } from '@/api/client'
  import { replicaLabel } from '@/lib/storage-status-labels'
  import { localStatusLabel } from '@/lib/storage-topology'
  import { formatBytes, formatNumber } from '@/lib/utils'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import DataTableFrame from '$lib/components/app/DataTableFrame.svelte'
  import ProviderIdentityCell from '$lib/components/app/ProviderIdentityCell.svelte'
  import RelativeTime from '$lib/components/app/RelativeTime.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import { tableHeaderRowClassName } from '$lib/components/app/table'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Table from '$lib/components/ui/table/index.js'
  import * as Tooltip from '$lib/components/ui/tooltip/index.js'
  import DataSetHealthBadges, { dataSetHealthDetails } from './DataSetHealthBadges.svelte'

  let {
    versions,
    onOpenProvenance,
  }: {
    versions: BucketStorageRiskVersion[]
    onOpenProvenance: (version: BucketStorageRiskVersion) => void
  } = $props()
</script>

{#snippet riskDataSets(dataSets: BucketStorageRiskDataSet[])}
  <div class="flex min-w-0 flex-col gap-2">
    {#each dataSets as row (row.local_data_set_id)}
      {const details = $derived(dataSetHealthDetails(row.local_status, row.storage_health))}
      <div class="flex min-w-0 flex-col gap-1">
        <div class="flex min-w-0 flex-wrap items-center gap-1.5">
          <StatusBadge tone="neutral">{replicaLabel(row.copy_index)}</StatusBadge>
          <ProviderIdentityCell providerID={row.provider_id} identity={row.provider_identity} />
          <DataSetHealthBadges health={row.storage_health} />
        </div>
        <div class="flex min-w-0 flex-wrap items-center gap-1 text-muted-foreground" title={details}>
          <span class="font-mono">#{row.local_data_set_id}</span> ·
          <span>Local status: {localStatusLabel(row.local_status)}</span>
          {#if row.data_set_id}
            · <CopyableValue label="Data set ID" value={row.data_set_id} monospace maxLength={18} />
          {/if}
        </div>
      </div>
    {:else}
      <span class="text-muted-foreground">—</span>
    {/each}
  </div>
{/snippet}

<DataTableFrame>
  <Table.Root class="min-w-[960px] table-fixed">
    <Table.Header>
      <Table.Row class={tableHeaderRowClassName}>
        <Table.Head class="w-[21%] px-4">Object</Table.Head>
        <Table.Head class="w-[18%] px-4">Version</Table.Head>
        <Table.Head class="w-[9%] px-4 text-right">Size</Table.Head>
        <Table.Head class="w-[24%] px-4">Risk data sets</Table.Head>
        <Table.Head class="w-[13%] px-4">Readability</Table.Head>
        <Table.Head class="w-[9%] px-4">Updated</Table.Head>
        <Table.Head class="w-[6%] px-4 text-right"><span class="sr-only">Actions</span></Table.Head>
      </Table.Row>
    </Table.Header>
    <Table.Body>
      {#each versions as version (version.version_id)}
        <Table.Row>
          <Table.Cell class="px-4">
            <div class="flex min-w-0 flex-col gap-1">
              <div class="flex min-w-0 items-center gap-1.5">
                <HugeiconsIcon icon={File01Icon} size={16} class="shrink-0 text-muted-foreground" aria-hidden="true" />
                <CopyableValue label="Object key" value={version.key} maxLength={64} />
              </div>
              <span class="text-muted-foreground">{version.in_cache ? 'Cached locally' : 'Not cached locally'}</span>
            </div>
          </Table.Cell>
          <Table.Cell class="px-4">
            <div class="flex min-w-0 flex-wrap items-center gap-2">
              <CopyableValue label="Version" value={version.version_id} monospace maxLength={22} />
              {#if version.is_current}
                <StatusBadge tone="success">Current</StatusBadge>
              {/if}
            </div>
          </Table.Cell>
          <Table.Cell class="px-4 text-right tabular-nums">{formatBytes(version.size)}</Table.Cell>
          <Table.Cell class="px-4">{@render riskDataSets(version.risk_data_sets)}</Table.Cell>
          <Table.Cell class="px-4 whitespace-normal">
            <span class="text-muted-foreground" title="Recorded readable alternatives on non-risk data sets">
              Recorded readable alternatives: {formatNumber(version.readable_alternative_count)}
            </span>
          </Table.Cell>
          <Table.Cell class="px-4 whitespace-normal">
            <RelativeTime value={version.updated_at} />
          </Table.Cell>
          <Table.Cell class="px-4 text-right">
            <Tooltip.Root>
              <Tooltip.Trigger>
                {#snippet child({ props })}
                  <Button
                    {...props}
                    variant="ghost"
                    size="icon-sm"
                    aria-label={`Open provenance for ${version.version_id}`}
                    onclick={() => onOpenProvenance(version)}
                  >
                    <HugeiconsIcon icon={FingerPrintIcon} data-icon="inline-start" aria-hidden="true" />
                  </Button>
                {/snippet}
              </Tooltip.Trigger>
              <Tooltip.Content>Provenance</Tooltip.Content>
            </Tooltip.Root>
          </Table.Cell>
        </Table.Row>
      {/each}
    </Table.Body>
  </Table.Root>
</DataTableFrame>
