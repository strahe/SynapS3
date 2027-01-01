<script lang="ts">
  import { DatabaseIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import type { ObservabilityDataSetObservation, ObservabilityProviderObservation, ProviderProfile } from '@/api/client'
  import RetryButton from '@/features/tasks/RetryButton.svelte'
  import { activePiecesValue } from '@/lib/data-set-storage-health'
  import { errorMessage } from '@/lib/errors'
  import { providerDisplayName, providerLocationLabel, providerRegistryLabel } from '@/lib/provider-display'
  import { replicaLabel } from '@/lib/storage-status-labels'
  import {
    dataSetChainIDValue,
    formatOptionalTopologyText,
    freshnessLabel,
    localStatusLabel,
    localStatusTone,
    type StorageTopologyProviderRow,
  } from '@/lib/storage-topology'
  import { cn } from '@/lib/utils'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import CursorPagination from '$lib/components/app/CursorPagination.svelte'
  import DataTableFrame from '$lib/components/app/DataTableFrame.svelte'
  import EmptyState from '$lib/components/app/EmptyState.svelte'
  import OptionalCopyableValue from '$lib/components/app/OptionalCopyableValue.svelte'
  import PageError from '$lib/components/app/PageError.svelte'
  import ProviderUploadSpeedButton from '$lib/components/app/ProviderUploadSpeedButton.svelte'
  import RowDetailsButton from '$lib/components/app/RowDetailsButton.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import { rowClick, tableHeaderRowClassName } from '$lib/components/app/table'
  import { Skeleton } from '$lib/components/ui/skeleton/index.js'
  import * as Table from '$lib/components/ui/table/index.js'
  import * as Tooltip from '$lib/components/ui/tooltip/index.js'
  import SignalBadge from './SignalBadge.svelte'
  import StorageConfirmationsBadge from './StorageConfirmationsBadge.svelte'
  import UploadSpeedText from './UploadSpeedText.svelte'

  type DataSet = ObservabilityDataSetObservation
  type Inventory =
    | {
        kind: 'providers'
        rows: StorageTopologyProviderRow[]
        scoped: boolean
        select: (id: string) => void
        isTesting: (id: string) => boolean
        testUploadSpeed: (id: string, name: string) => void
      }
    | {
        kind: 'data-sets'
        rows: DataSet[]
        providers: Map<string, ObservabilityProviderObservation>
        confirmations: Record<string, number>
        select: (item: DataSet) => void
      }

  let {
    inventory,
    page,
    total,
    pageSize,
    loading,
    error,
    onPageChange,
    onRetry,
  }: {
    inventory: Inventory
    page: number
    total: number
    pageSize: number
    loading: boolean
    error?: unknown
    onPageChange: (page: number) => void
    onRetry: () => void
  } = $props()

  const pages = $derived(Math.max(1, Math.ceil(total / pageSize)))
  const showProviders = $derived(inventory.kind === 'providers')
  const noun = $derived(showProviders ? 'providers' : 'data sets')
  const headers = $derived(
    showProviders
      ? ['Provider', 'Health', 'FWSS', 'Service URL', 'Last checked']
      : ['Bucket', 'Replica', 'Provider', 'Data set', 'Local status', 'Health', 'Pieces', 'Last checked']
  )
</script>

{#snippet providerName(id: string, profile?: ProviderProfile, showLocation = true)}
  {const name = $derived(profile?.name?.trim())}
  {const location = $derived(
    showLocation && providerLocationLabel(profile?.registry_snapshot?.pdp_offering?.location, { compact: true })
  )}
  <div class="flex min-w-0 max-w-64 flex-col">
    {#if name}
      <span class="truncate font-medium">{name}</span>
    {/if}
    <div class={cn('flex min-w-0 items-center gap-1', name ? 'text-xs text-muted-foreground' : 'font-medium')}>
      <CopyableValue label="Registry ID" value={id} displayValue={providerRegistryLabel(id)} />
      {#if location}
        <Tooltip.Root>
          <Tooltip.Trigger>
            {#snippet child({ props })}
              <span {...props} class="truncate text-xs text-muted-foreground">· {location}</span>
            {/snippet}
          </Tooltip.Trigger>
          <Tooltip.Content role="tooltip">Provider-declared location</Tooltip.Content>
        </Tooltip.Root>
      {/if}
    </div>
  </div>
{/snippet}

{#snippet providerRow(row: StorageTopologyProviderRow, table: Extract<Inventory, { kind: 'providers' }>)}
  {const provider = $derived(row.provider)}
  {const profile = $derived(provider?.provider_profile)}
  {const name = $derived(providerDisplayName(row.providerID, profile?.name))}
  {const starting = $derived(table.isTesting(row.providerID))}
  {const test = $derived(provider?.upload_speed_test)}
  {const open = () => table.select(row.providerID)}
  <Table.Row class="cursor-pointer" onclick={rowClick(open)}>
    <Table.Cell class="px-4">{@render providerName(row.providerID, profile)}</Table.Cell>
    <Table.Cell class="px-4">
      <div class="grid grid-cols-[6.5rem_1.75rem_5.5rem] items-center gap-1 text-xs text-muted-foreground">
        <div><SignalBadge status={row.status} signal={provider?.signal} /></div>
        {#if test?.retryable}
          <div class="col-span-2"><RetryButton taskID={test.retry_task_id} /></div>
        {:else}
          <ProviderUploadSpeedButton
            {provider}
            {name}
            {starting}
            compact
            onTest={() => table.testUploadSpeed(row.providerID, name)}
          />
          <UploadSpeedText {test} testing={starting || test?.state === 'testing'} hideUntested />
        {/if}
      </div>
    </Table.Cell>
    <Table.Cell class="px-4">
      {#if !profile?.approved_checked_at && !profile?.endorsed_checked_at}
        <span class="text-muted-foreground">Unknown</span>
      {:else if profile.approved_checked_at && profile.endorsed_checked_at && !profile.approved && !profile.endorsed}
        <span class="text-muted-foreground">Not listed</span>
      {:else}
        <div class="flex gap-1">
          {#if !profile.approved_checked_at}
            <StatusBadge>Approved unknown</StatusBadge>
          {:else if profile.approved}
            <StatusBadge tone="success">Approved</StatusBadge>
          {/if}
          {#if !profile.endorsed_checked_at}
            <StatusBadge>Endorsed unknown</StatusBadge>
          {:else if profile.endorsed}
            <StatusBadge tone="success">Endorsed</StatusBadge>
          {/if}
        </div>
      {/if}
    </Table.Cell>
    <Table.Cell class="max-w-72 px-4">
      <OptionalCopyableValue
        label="Service URL"
        value={formatOptionalTopologyText(provider?.facts.service_url)}
        linkHref={provider?.facts.service_url}
        maxLength={36}
      />
    </Table.Cell>
    <Table.Cell class="px-4">{row.freshness ? freshnessLabel(row.freshness) : '—'}</Table.Cell>
    <Table.Cell class="px-4 text-right"><RowDetailsButton label={name} onClick={open} /></Table.Cell>
  </Table.Row>
{/snippet}

{#snippet dataSetRow(dataSet: DataSet, table: Extract<Inventory, { kind: 'data-sets' }>)}
  {const facts = $derived(dataSet.facts)}
  {const open = () => table.select(dataSet)}
  <Table.Row class="cursor-pointer" onclick={rowClick(open)}>
    <Table.Cell class="px-4">
      <a href={`/buckets/${encodeURIComponent(facts.bucket_name)}`} class="font-medium hover:underline">
        {facts.bucket_name}
      </a>
    </Table.Cell>
    <Table.Cell class="px-4">{replicaLabel(facts.copy_index)}</Table.Cell>
    <Table.Cell class="px-4">
      {@render providerName(facts.provider_id, table.providers.get(facts.provider_id)?.provider_profile, false)}
    </Table.Cell>
    <Table.Cell class="px-4">
      <OptionalCopyableValue label="Chain data set" value={dataSetChainIDValue(dataSet)} />
    </Table.Cell>
    <Table.Cell class="px-4">
      <div class="flex items-center gap-2">
        <StatusBadge tone={localStatusTone(facts.local_status)}>{localStatusLabel(facts.local_status)}</StatusBadge>
        <StorageConfirmationsBadge count={table.confirmations[facts.local_data_set_id] ?? 0} />
      </div>
    </Table.Cell>
    <Table.Cell class="px-4"><SignalBadge status={dataSet.signal.status} signal={dataSet.signal} /></Table.Cell>
    <Table.Cell class="px-4 text-right">{activePiecesValue(facts)}</Table.Cell>
    <Table.Cell class="px-4">{freshnessLabel(dataSet.signal.freshness)}</Table.Cell>
    <Table.Cell class="px-4 text-right">
      <RowDetailsButton label={`${facts.bucket_name} ${replicaLabel(facts.copy_index)}`} onClick={open} />
    </Table.Cell>
  </Table.Row>
{/snippet}

{#if error}
  <PageError title={`Could not load ${noun}`} description={errorMessage(error)} {onRetry} />
{:else}
  <section
    aria-label={showProviders ? 'Providers' : 'Data sets'}
    tabindex="-1"
    class="flex scroll-mt-4 flex-col gap-3 outline-none"
  >
    <DataTableFrame>
      <Table.Root class={showProviders ? 'min-w-[820px]' : 'min-w-[860px]'}>
        <Table.Header>
          <Table.Row class={tableHeaderRowClassName}>
            {#each headers as column (column)}
              <Table.Head class={cn('px-4', column === 'Pieces' && 'text-right')}>{column}</Table.Head>
            {/each}
            <Table.Head class="w-10 px-4"><span class="sr-only">Details</span></Table.Head>
          </Table.Row>
        </Table.Header>
        <Table.Body>
          {#if loading || inventory.rows.length === 0}
            <Table.Row>
              <Table.Cell colspan={headers.length + 1} class="h-60">
                {#if loading}
                  <div role="status" aria-label="Loading" class="flex flex-col gap-3 p-6">
                    <Skeleton class="h-6 w-48" />
                    <Skeleton class="h-5 w-full" />
                    <Skeleton class="h-5 w-5/6" />
                    <Skeleton class="h-5 w-2/3" />
                  </div>
                {:else}
                  <EmptyState
                    bordered={false}
                    title={`No ${noun} found`}
                    description={`No ${noun} match the current filters.`}
                  >
                    {#snippet icon()}
                      <HugeiconsIcon icon={DatabaseIcon} aria-hidden="true" />
                    {/snippet}
                  </EmptyState>
                {/if}
              </Table.Cell>
            </Table.Row>
          {:else if inventory.kind === 'providers'}
            {#each inventory.rows as row (row.providerID)}
              {@render providerRow(row, inventory)}
            {/each}
          {:else}
            {#each inventory.rows as item (item.facts.local_data_set_id)}
              {@render dataSetRow(item, inventory)}
            {/each}
          {/if}
        </Table.Body>
      </Table.Root>
    </DataTableFrame>
    {#if inventory.kind === 'providers' && inventory.scoped}
      <div class="text-sm text-muted-foreground">
        Bucket filter shows providers connected to the loaded topology snapshot.
      </div>
    {/if}
    <CursorPagination
      summary={`Page ${page} of ${pages} · ${total} total`}
      hasPrevious={page > 1}
      hasNext={page < pages}
      onPrevious={() => onPageChange(page - 1)}
      onNext={() => onPageChange(page + 1)}
    />
  </section>
{/if}
