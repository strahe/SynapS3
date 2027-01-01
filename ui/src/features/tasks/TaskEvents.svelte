<script lang="ts">
  import { CancelCircleIcon, CheckmarkCircle02Icon, CircleIcon, HistoryIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import type { TaskEvent, TaskProviderSelection } from '@/api/client'
  import { providerSelectionBlockedReason } from '@/lib/provider-replacement'
  import ProviderIdentityCell from '$lib/components/app/ProviderIdentityCell.svelte'
  import RelativeTime from '$lib/components/app/RelativeTime.svelte'
  import * as Empty from '$lib/components/ui/empty/index.js'
  import { Separator } from '$lib/components/ui/separator/index.js'
  import * as Table from '$lib/components/ui/table/index.js'

  let { events }: { events: TaskEvent[] } = $props()

  const eventLabels: Record<string, string> = {
    created: 'Created',
    retry: 'Retry scheduled',
    retry_scheduled: 'Retry scheduled',
    completed: 'Completed',
    failed: 'Failed',
    cancelled: 'Cancelled',
    superseded: 'New execution created',
    acknowledged: 'Acknowledged',
    effect_admitted: 'Operation started',
    pending: 'Retry scheduled',
    retired: 'Retired',
    waiting: 'Waiting',
    wait: 'Waiting',
    provider_selection: 'Provider selection',
  }
  const tierLabels: Record<string, string> = { approved: 'Approved', endorsed: 'Endorsed', none: 'None' }

  function eventSummary(event: TaskEvent) {
    const attempt = event.next_attempt || event.attempt
    return [attempt ? `Attempt ${attempt}` : '', event.retry_task_id ? `Task ${event.retry_task_id}` : '']
      .filter(Boolean)
      .join(' · ')
  }
</script>

{#snippet providerSelection(selection: TaskProviderSelection)}
  <div class="flex w-full min-w-0 flex-col gap-2 text-muted-foreground">
    <span>Eligible providers: {selection.eligible_count} · Needed: {selection.requested_count}</span>
    <span>Required tier: {tierLabels[selection.tier] ?? 'Unknown'}</span>
    {#if selection.tier !== 'none'}
      <span>Required provider already included: {selection.has_trusted ? 'Yes' : 'No'}</span>
    {/if}
    {#if selection.tier_checked_at}
      <span>Tier checked: <RelativeTime value={selection.tier_checked_at} /></span>
    {/if}
    {#if selection.rejected_total > 0}
      <details>
        <summary class="cursor-pointer">Excluded providers ({selection.rejected_total})</summary>
        <Table.Root aria-label="Provider exclusions" class="mt-2">
          <Table.Header>
            <Table.Row>
              <Table.Head class="px-3">Provider</Table.Head>
              <Table.Head class="px-3">Reason</Table.Head>
              <Table.Head class="px-3">Health checked</Table.Head>
            </Table.Row>
          </Table.Header>
          <Table.Body>
            {#each selection.rejections as provider (provider.provider_id)}
              <Table.Row>
                <Table.Cell class="px-3">
                  <ProviderIdentityCell providerID={provider.provider_id} identity={provider.provider_identity} />
                </Table.Cell>
                <Table.Cell class="px-3 whitespace-normal">
                  {providerSelectionBlockedReason(provider.reason)}
                </Table.Cell>
                <Table.Cell class="px-3">
                  {#if provider.observation_checked_at}
                    <RelativeTime value={provider.observation_checked_at} />
                  {:else}
                    Not checked
                  {/if}
                </Table.Cell>
              </Table.Row>
            {/each}
          </Table.Body>
        </Table.Root>
        {#if selection.rejected_omitted > 0}
          <p>{selection.rejected_omitted} more providers omitted.</p>
        {/if}
      </details>
    {/if}
  </div>
{/snippet}

{#if events.length}
  <ol>
    {#each events as event, index (event.sequence)}
      {const icon = $derived(
        event.type === 'failed' ? CancelCircleIcon : event.type === 'completed' ? CheckmarkCircle02Icon : CircleIcon
      )}
      {const summary = $derived(eventSummary(event))}
      <li class="flex gap-3">
        <div class="flex w-5 shrink-0 flex-col items-center gap-1 py-1">
          <HugeiconsIcon {icon} aria-hidden="true" size={16} class="text-muted-foreground" />
          {#if index < events.length - 1}
            <Separator orientation="vertical" class="min-h-5 flex-1" />
          {/if}
        </div>
        <div class="flex min-w-0 flex-1 flex-wrap items-start justify-between gap-x-4 gap-y-1 pb-5">
          <div class="flex min-w-0 flex-col gap-1">
            <span>{eventLabels[event.type] ?? 'Task updated'}</span>
            {#if summary}
              <span class="text-muted-foreground">{summary}</span>
            {/if}
          </div>
          <RelativeTime value={event.created_at} class="text-muted-foreground" />
          {#if event.provider_selection}
            {@render providerSelection(event.provider_selection)}
          {/if}
        </div>
      </li>
    {/each}
  </ol>
{:else}
  <Empty.Root>
    <Empty.Header>
      <Empty.Media variant="icon"><HugeiconsIcon icon={HistoryIcon} aria-hidden="true" /></Empty.Media>
      <Empty.Title>No events recorded</Empty.Title>
    </Empty.Header>
  </Empty.Root>
{/if}
