<script lang="ts">
  import { Alert02Icon, Database01Icon, Exchange01Icon, RefreshCwIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { type MutationState, useMutationState } from '@tanstack/svelte-query'
  import type { StorageDataSetSummary } from '@/api/client'
  import { href } from '@/app/router.svelte'
  import {
    dataSetNeedsStorageRiskReview,
    dataSetStorageImpactLabel,
    dataSetStorageImpactTone,
  } from '@/lib/bucket-storage-risk'
  import { errorMessage } from '@/lib/errors'
  import { dataSetGenerationLabel, dataSetGenerationTone, dataSetSetupMessage } from '@/lib/provider-replacement'
  import { providerUploadSpeedLabel, providerUploadSpeedShortLabel } from '@/lib/provider-upload-speed'
  import { replicaLabel } from '@/lib/storage-status-labels'
  import {
    type BucketStorageDataSetTopologyLinkModel,
    bucketStorageDataSetTopologyLinkModel,
  } from '@/lib/storage-topology'
  import { formatNumber } from '@/lib/utils'
  import { mutations } from '@/queries'
  import Banner from '$lib/components/app/Banner.svelte'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import DataTableFrame from '$lib/components/app/DataTableFrame.svelte'
  import EmptyState from '$lib/components/app/EmptyState.svelte'
  import ProviderIdentityCell from '$lib/components/app/ProviderIdentityCell.svelte'
  import RowActionItem from '$lib/components/app/RowActionItem.svelte'
  import RowActionsMenu from '$lib/components/app/RowActionsMenu.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import TransactionHashes from '$lib/components/app/TransactionHashes.svelte'
  import { tableHeaderRowClassName } from '$lib/components/app/table'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Card from '$lib/components/ui/card/index.js'
  import * as Field from '$lib/components/ui/field/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'
  import { Switch } from '$lib/components/ui/switch/index.js'
  import * as Table from '$lib/components/ui/table/index.js'
  import DataSetHealthBadges, { dataSetHealthDetails } from './DataSetHealthBadges.svelte'
  import ReplaceProviderDialog from './ReplaceProviderDialog.svelte'

  let {
    bucketName,
    dataSets,
    onReview,
  }: {
    bucketName: string
    dataSets: StorageDataSetSummary[]
    onReview: (id: number) => void
  } = $props()

  const currentLabel = 'Current object versions referencing this data set'
  const totalLabel = 'Total non-delete-marker versions referencing this data set'
  const showRetiredID = $props.id()
  const check = mutations.refreshDataSetStorageHealth()
  const pendingReplacements = useMutationState<MutationState<unknown, Error, { bucket: string; dataSetID: number }>>({
    filters: { mutationKey: ['startProviderReplacement'], status: 'pending' },
  })
  let showRetired = $state(false)
  let replacementTarget = $state.raw<StorageDataSetSummary | null>(null)
  const visible = $derived(
    showRetired ? dataSets : dataSets.filter((row) => row.is_current || row.status !== 'retired')
  )
  const hiddenCount = $derived(dataSets.length - visible.length)
</script>

{#snippet databaseIcon()}
  <HugeiconsIcon icon={Database01Icon} aria-hidden="true" />
{/snippet}

{#snippet topologyLink(link: BucketStorageDataSetTopologyLinkModel)}
  <a href={href('/storage-topology', { ...link.search })} class="block min-w-0 truncate font-mono hover:underline">
    {link.label}
  </a>
{/snippet}

{#snippet health(dataSet: StorageDataSetSummary)}
  {const details = $derived(dataSetHealthDetails(dataSet.status, dataSet.storage_health))}
  {const setupMessage = $derived(dataSetSetupMessage(dataSet))}
  <div class="flex min-w-0 flex-col gap-1">
    <div class="flex min-w-0 flex-wrap items-center gap-2">
      <DataSetHealthBadges health={dataSet.storage_health} />
    </div>
    <div class="truncate text-muted-foreground" title={details}>{details}</div>
    {#if dataSet.tx_hash || dataSet.confirmed_tx_hash}
      <details>
        <summary class="cursor-pointer whitespace-normal">Creation transactions</summary>
        <TransactionHashes txHash={dataSet.tx_hash} confirmedTxHash={dataSet.confirmed_tx_hash} />
      </details>
    {/if}
    {#if setupMessage}
      <p class="truncate text-muted-foreground" title={setupMessage}>{setupMessage}</p>
    {/if}
  </div>
{/snippet}

{#if dataSets.length === 0}
  <EmptyState
    icon={databaseIcon}
    title="No data sets yet"
    description="Data sets appear once this bucket stores its first replica with a provider."
  />
{:else}
  <Card.Root size="sm">
    <Card.Header class="flex flex-row flex-wrap items-center justify-between gap-3">
      <Card.Title>Data sets</Card.Title>
      <Card.Action class="flex flex-wrap items-center gap-3">
        <Field.Field orientation="horizontal" class="w-auto">
          <Switch id={showRetiredID} size="sm" bind:checked={showRetired} />
          <Field.Label for={showRetiredID}>Show retired</Field.Label>
        </Field.Field>
        <Button
          variant="outline"
          size="sm"
          disabled={check.isPending}
          onclick={() => check.mutate({ bucket: bucketName })}
        >
          {#if check.isPending}
            <Spinner data-icon="inline-start" aria-hidden="true" />
          {:else}
            <HugeiconsIcon icon={RefreshCwIcon} data-icon="inline-start" aria-hidden="true" />
          {/if}
          Check now
        </Button>
      </Card.Action>
      {#if hiddenCount > 0}
        <Card.Description class="basis-full">
          Storage health includes {formatNumber(hiddenCount)} hidden retired data {hiddenCount === 1 ? 'set' : 'sets'}.
        </Card.Description>
      {/if}
    </Card.Header>
    <Card.Content class="flex min-w-0 flex-col gap-3">
      {#if check.isError}
        <Banner tone="danger" title="Could not check data set health">{errorMessage(check.error)}</Banner>
      {/if}
      {#if visible.length === 0}
        <EmptyState icon={databaseIcon} title="All data sets are retired" />
      {:else}
        <DataTableFrame>
          <Table.Root class="min-w-[1000px] table-fixed">
            <Table.Header>
              <Table.Row class={tableHeaderRowClassName}>
                <Table.Head class="w-[10%] px-4">Replica</Table.Head>
                <Table.Head class="w-[17%] px-4">Provider</Table.Head>
                <Table.Head class="w-[12%] px-4 text-right">Upload speed</Table.Head>
                <Table.Head class="w-[11%] px-4">Data set</Table.Head>
                <Table.Head class="w-[15%] px-4">Storage health</Table.Head>
                <Table.Head class="w-[14%] px-4">Impact</Table.Head>
                <Table.Head class="w-[8%] px-4 text-right" aria-label={currentLabel}>Current</Table.Head>
                <Table.Head class="w-[7%] px-4 text-right" aria-label={totalLabel}>Total</Table.Head>
                <Table.Head class="w-[6%] px-4 text-right"><span class="sr-only">Actions</span></Table.Head>
              </Table.Row>
            </Table.Header>
            <Table.Body>
              {#each visible as row (row.id)}
                {const link = $derived(bucketStorageDataSetTopologyLinkModel(bucketName, row))}
                {const generation = $derived(dataSetGenerationLabel(row))}
                {const impact = $derived(dataSetStorageImpactLabel(row))}
                {const needsReview = $derived(dataSetNeedsStorageRiskReview(row))}
                <Table.Row>
                  <Table.Cell class="overflow-hidden px-4">
                    <span class="block truncate font-medium">{replicaLabel(row.copy_index)}</span>
                    <StatusBadge tone={dataSetGenerationTone(row)} class="mt-1 max-w-full" title={generation}>
                      <span class="truncate">{generation}</span>
                    </StatusBadge>
                  </Table.Cell>
                  <Table.Cell class="overflow-hidden px-4">
                    <ProviderIdentityCell providerID={row.provider_id} identity={row.provider_identity} />
                  </Table.Cell>
                  <Table.Cell class="overflow-hidden px-4 text-right tabular-nums">
                    <span
                      class="block truncate"
                      title={row.upload_speed_unavailable_reason || providerUploadSpeedLabel(row.upload_speed_test)}
                    >
                      {row.upload_speed_unavailable_reason
                        ? 'Unavailable'
                        : providerUploadSpeedShortLabel(row.upload_speed_test)}
                    </span>
                  </Table.Cell>
                  <Table.Cell class="overflow-hidden px-4">
                    {#if link.copyValue}
                      <CopyableValue label="Data set ID" value={link.copyValue} monospace maxLength={24}>
                        {@render topologyLink(link)}
                      </CopyableValue>
                    {:else}
                      {@render topologyLink(link)}
                    {/if}
                  </Table.Cell>
                  <Table.Cell class="overflow-hidden px-4">{@render health(row)}</Table.Cell>
                  <Table.Cell class="overflow-hidden px-4">
                    <StatusBadge tone={dataSetStorageImpactTone(row)} class="h-auto max-w-full" title={impact}>
                      <span class="whitespace-normal">{impact}</span>
                    </StatusBadge>
                  </Table.Cell>
                  <Table.Cell
                    class="px-4 text-right tabular-nums"
                    aria-label={`${currentLabel}: ${formatNumber(row.current_version_count)}`}
                    title={currentLabel}
                  >
                    {formatNumber(row.current_version_count)}
                  </Table.Cell>
                  <Table.Cell
                    class="px-4 text-right tabular-nums"
                    aria-label={`${totalLabel}: ${formatNumber(row.referenced_version_count)}`}
                    title={totalLabel}
                  >
                    {formatNumber(row.referenced_version_count)}
                  </Table.Cell>
                  <Table.Cell class="px-4 text-right">
                    {#if needsReview || row.replaceable}
                      <RowActionsMenu label={replicaLabel(row.copy_index)}>
                        {#if needsReview}
                          <RowActionItem onSelect={() => onReview(row.id)}>
                            <HugeiconsIcon icon={Alert02Icon} data-icon="inline-start" aria-hidden="true" />
                            Review affected versions
                          </RowActionItem>
                        {/if}
                        {#if row.replaceable}
                          {const pending = $derived(
                            pendingReplacements.some(
                              ({ variables }) => variables?.bucket === bucketName && variables.dataSetID === row.id
                            )
                          )}
                          <RowActionItem
                            disabledReason={pending ? 'A replacement request is pending.' : undefined}
                            onSelect={() => (replacementTarget = row)}
                          >
                            <HugeiconsIcon icon={Exchange01Icon} data-icon="inline-start" aria-hidden="true" />
                            Replace provider
                          </RowActionItem>
                        {/if}
                      </RowActionsMenu>
                    {/if}
                  </Table.Cell>
                </Table.Row>
              {/each}
            </Table.Body>
          </Table.Root>
        </DataTableFrame>
      {/if}
    </Card.Content>
  </Card.Root>
{/if}

{#if replacementTarget}
  <ReplaceProviderDialog {bucketName} dataSet={replacementTarget} onClose={() => (replacementTarget = null)} />
{/if}
