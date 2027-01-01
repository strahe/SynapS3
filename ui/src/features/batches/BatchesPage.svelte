<script lang="ts">
  import { Layers01Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { createMutation, createQuery, useQueryClient } from '@tanstack/svelte-query'
  import { toast } from 'svelte-sonner'
  import { api, type CommitBatch, type CommitBatchStatus } from '@/api/client'
  import { href, navigate, route } from '@/app/router.svelte'
  import RetryButton from '@/features/tasks/RetryButton.svelte'
  import { errorMessage } from '@/lib/errors'
  import { refreshAfterEvent } from '@/lib/event-refresh'
  import { providerDisplayName } from '@/lib/provider-display'
  import type { StatusTone } from '@/lib/status'
  import { formatBytes } from '@/lib/utils'
  import { invalidate, queries } from '@/queries'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import CursorPagination from '$lib/components/app/CursorPagination.svelte'
  import DataTableFrame from '$lib/components/app/DataTableFrame.svelte'
  import DetailBody from '$lib/components/app/DetailBody.svelte'
  import DetailHeader from '$lib/components/app/DetailHeader.svelte'
  import EmptyState from '$lib/components/app/EmptyState.svelte'
  import PageError from '$lib/components/app/PageError.svelte'
  import PageHeader from '$lib/components/app/PageHeader.svelte'
  import RefreshButton from '$lib/components/app/RefreshButton.svelte'
  import RelativeTime from '$lib/components/app/RelativeTime.svelte'
  import RowDetailsButton from '$lib/components/app/RowDetailsButton.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import TableSkeleton from '$lib/components/app/TableSkeleton.svelte'
  import { rowClick, tableHeaderRowClassName } from '$lib/components/app/table'
  import * as Alert from '$lib/components/ui/alert/index.js'
  import { Button } from '$lib/components/ui/button/index.js'
  import { Label } from '$lib/components/ui/label/index.js'
  import * as Select from '$lib/components/ui/select/index.js'
  import * as Sheet from '$lib/components/ui/sheet/index.js'
  import { Skeleton } from '$lib/components/ui/skeleton/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'
  import * as Table from '$lib/components/ui/table/index.js'
  import BatchDetails from './BatchDetails.svelte'

  const statuses: { value: CommitBatchStatus | 'all'; label: string; tone: StatusTone }[] = [
    { value: 'all', label: 'All statuses', tone: 'neutral' },
    { value: 'collecting', label: 'Collecting data', tone: 'neutral' },
    { value: 'ready', label: 'Ready to submit', tone: 'info' },
    { value: 'submitted', label: 'Awaiting confirmation', tone: 'info' },
    { value: 'confirmed', label: 'Completed', tone: 'success' },
    { value: 'abandoned', label: 'Stopped', tone: 'warning' },
  ]
  const status = $derived(statuses.find((item) => item.value === route.search.status)?.value ?? 'collecting')
  let page = $derived({ status, cursors: [] as string[] })
  let selected = $state<string | null>(null)
  let titleRef = $state<HTMLElement | null>(null)
  const queryClient = useQueryClient()
  const batches = createQuery(() =>
    queries.commitBatches(page.status === 'all' ? undefined : page.status, page.cursors.at(-1))
  )
  const detail = createQuery(() => queries.commitBatch(selected))
  const batch = $derived(detail.data)
  const seal = createMutation(() => ({
    mutationFn: api.sealCommitBatch,
    onSuccess: (result) => {
      toast.success('Batch submission requested', { description: `Batch ${result.request_id}` })
    },
    onError: (error) => {
      toast.error('Could not submit the batch', { description: errorMessage(error) })
    },
    onSettled: refresh,
  }))

  function refresh() {
    invalidate(queryClient, 'commitBatches', 'commitBatch')
    refreshAfterEvent(queryClient, ['tasks'])
  }

  function changeStatus(next: string) {
    navigate('/commit-batches', { status: next === 'collecting' ? undefined : next }, { replace: true })
  }
</script>

{#snippet statusBadge(item: CommitBatch)}
  {#if item.task_status === 'failed'}
    <StatusBadge tone="danger">Needs attention</StatusBadge>
  {:else if item.seal_requested_at}
    <StatusBadge tone="info">Submission requested</StatusBadge>
  {:else}
    {const match = $derived(statuses.find((entry) => entry.value === item.status))}
    <StatusBadge tone={match?.tone}>{match?.label ?? 'Unknown'}</StatusBadge>
  {/if}
{/snippet}

{#snippet sealButton(item: CommitBatch)}
  {#if item.can_seal}
    <Button variant="outline" size="sm" disabled={seal.isPending} onclick={() => seal.mutate(item.request_id)}>
      {#if seal.isPending && seal.variables === item.request_id}
        <Spinner data-icon="inline-start" aria-hidden="true" />
      {/if}
      Submit next batch
    </Button>
  {/if}
{/snippet}

{#snippet detailBadge()}
  {#if batch}
    {@render statusBadge(batch)}
  {/if}
{/snippet}

{#snippet detailActions()}
  {#if batch}
    {@render sealButton(batch)}
    {#if batch.task?.retryable}
      <RetryButton taskID={batch.task.retry_task_id} warning={batch.task.retry_warning} />
    {/if}
  {/if}
{/snippet}

<section class="flex flex-col gap-6 p-6">
  <PageHeader title="Batches">
    {#snippet actions()}
      <RefreshButton onClick={refresh} refreshing={batches.isFetching} />
    {/snippet}
  </PageHeader>
  <div class="flex items-center gap-2">
    <Label for="batch-status">Status</Label>
    <Select.Root type="single" items={statuses} value={status} onValueChange={changeStatus}>
      <Select.Trigger id="batch-status" class="w-56"><Select.Value /></Select.Trigger>
      <Select.Content>
        <Select.Group>
          {#each statuses as entry (entry.value)}
            <Select.Item value={entry.value} label={entry.label} />
          {/each}
        </Select.Group>
      </Select.Content>
    </Select.Root>
  </div>
  {#if batches.data?.batches.some((item) => item.can_seal)}
    <Alert.Root>
      <Alert.Description>
        Batches normally wait until full or until the timer expires. Submit next batch skips that wait for one batch.
        Submission still requires sufficient funds and FWSS approval.
      </Alert.Description>
    </Alert.Root>
  {/if}
  {#if batches.isError}
    <PageError
      title="Could not load batches"
      description={errorMessage(batches.error)}
      onRetry={() => batches.refetch()}
      retrying={batches.isFetching}
    />
  {:else if batches.isPending}
    <TableSkeleton />
  {:else if !batches.data.batches.length}
    <EmptyState title="No batches in this view" description="Choose another status to see other batches.">
      {#snippet icon()}
        <HugeiconsIcon icon={Layers01Icon} aria-hidden="true" />
      {/snippet}
    </EmptyState>
  {:else}
    <DataTableFrame>
      <Table.Root class="min-w-[960px]">
        <Table.Header>
          <Table.Row class={tableHeaderRowClassName}>
            <Table.Head class="px-4">Batch</Table.Head>
            <Table.Head class="px-4">Bucket</Table.Head>
            <Table.Head class="px-4">Provider</Table.Head>
            <Table.Head class="px-4 text-right">Pieces</Table.Head>
            <Table.Head class="px-4 text-right">Size</Table.Head>
            <Table.Head class="px-4">Waiting since</Table.Head>
            <Table.Head class="px-4">Submitted</Table.Head>
            <Table.Head class="px-4">Status</Table.Head>
            <Table.Head class="px-4 text-right"><span class="sr-only">Actions</span></Table.Head>
          </Table.Row>
        </Table.Header>
        <Table.Body>
          {#each batches.data.batches as item (item.request_id)}
            <Table.Row class="cursor-pointer" onclick={rowClick(() => (selected = item.request_id))}>
              <Table.Cell class="px-4">
                <CopyableValue value={item.request_id} label="Batch ID" monospace maxLength={16} />
              </Table.Cell>
              <Table.Cell class="px-4">
                <a href={href('/buckets/' + encodeURIComponent(item.bucket_name))} class="font-medium hover:underline">
                  {item.bucket_name}
                </a>
              </Table.Cell>
              <Table.Cell class="px-4">{providerDisplayName(item.provider_id, item.provider_name)}</Table.Cell>
              <Table.Cell class="px-4 text-right tabular-nums">{item.member_count}</Table.Cell>
              <Table.Cell class="px-4 text-right tabular-nums">
                {item.total_bytes === null ? '—' : formatBytes(item.total_bytes)}
              </Table.Cell>
              <Table.Cell class="px-4">
                <RelativeTime value={item.status === 'collecting' ? item.oldest_ready_at : null} />
              </Table.Cell>
              <Table.Cell class="px-4"><RelativeTime value={item.submitted_at} /></Table.Cell>
              <Table.Cell class="px-4">{@render statusBadge(item)}</Table.Cell>
              <Table.Cell class="px-4">
                <div class="flex items-center justify-end gap-2">
                  {@render sealButton(item)}
                  <RowDetailsButton label={`batch ${item.request_id}`} onClick={() => (selected = item.request_id)} />
                </div>
              </Table.Cell>
            </Table.Row>
          {/each}
        </Table.Body>
      </Table.Root>
    </DataTableFrame>
  {/if}
  <CursorPagination
    hasPrevious={page.cursors.length > 0}
    hasNext={Boolean(batches.data?.next_cursor)}
    onPrevious={() => (page = { ...page, cursors: page.cursors.slice(0, -1) })}
    onNext={() => {
      const next = batches.data?.next_cursor
      if (next) page = { ...page, cursors: [...page.cursors, next] }
    }}
  />
  <Sheet.Root
    open={selected !== null}
    onOpenChange={(open) => {
      if (!open) selected = null
    }}
  >
    <Sheet.Content
      side="right"
      class="data-[side=right]:w-[min(720px,calc(100vw-2rem))] data-[side=right]:sm:max-w-[720px]"
      onOpenAutoFocus={(event) => {
        event.preventDefault()
        titleRef?.focus({ preventScroll: true })
      }}
    >
      <DetailHeader
        bind:titleRef
        kind="Batch"
        title={batch
          ? `${batch.bucket_name} → ${providerDisplayName(batch.provider_id, batch.provider_name)}`
          : 'Batch'}
        badge={detailBadge}
        subtitle={batch && `${batch.member_count} ${batch.member_count === 1 ? 'piece' : 'pieces'}`}
        actions={batch?.can_seal || batch?.task?.retryable ? detailActions : undefined}
      />
      <DetailBody>
        {#if detail.isError}
          <PageError
            title="Could not load this batch"
            description={errorMessage(detail.error)}
            onRetry={() => detail.refetch()}
            retrying={detail.isFetching}
          />
        {:else if batch}
          <BatchDetails {batch} />
        {:else}
          <Skeleton class="h-48 w-full" />
        {/if}
      </DetailBody>
    </Sheet.Content>
  </Sheet.Root>
</section>
