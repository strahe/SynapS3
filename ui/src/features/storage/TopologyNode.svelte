<script lang="ts">
  import { DashboardSpeed01Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { Handle, type Node, type NodeProps, Position } from '@xyflow/svelte'
  import { activePiecesValue } from '@/lib/data-set-storage-health'
  import { providerRegistryLabel } from '@/lib/provider-display'
  import {
    bucketIssueTone,
    countLabel,
    dataSetDisplayLabel,
    freshnessLabel,
    type StorageTopologyNode,
  } from '@/lib/storage-topology'
  import { cn } from '@/lib/utils'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import * as Tooltip from '$lib/components/ui/tooltip/index.js'
  import SignalBadge from './SignalBadge.svelte'
  import UploadSpeedText from './UploadSpeedText.svelte'
  import { signalReasons } from './view'

  let { data, selected }: NodeProps<Node<{ item: StorageTopologyNode } | { label: string }>> = $props()
  const tones = {
    neutral: 'border-border bg-card',
    success: 'border-status-success/30 bg-status-success/10',
    warning: 'border-status-warning/30 bg-status-warning/10',
    danger: 'border-status-danger/30 bg-status-danger/10',
    info: 'border-status-info/30 bg-status-info/10',
  }
</script>

{#if 'label' in data}
  <div class="w-64 border-b px-1 pb-2 text-sm font-semibold text-muted-foreground">{data.label}</div>
{:else}
  {const node = $derived(data.item)}
  {const status = $derived(node.data.status ?? 'unknown')}
  {const signal = $derived(node.data.signal)}
  <div
    class={cn(
      'flex h-24 w-64 flex-col gap-1 rounded-md border p-2.5 text-xs text-muted-foreground shadow-xs',
      tones[node.tone],
      selected && 'ring-2 ring-ring'
    )}
  >
    {#if node.kind !== 'bucket'}
      <Handle type="target" position={Position.Left} class="opacity-0" />
    {/if}
    {#if node.kind !== 'provider'}
      <Handle type="source" position={Position.Right} class="opacity-0" />
    {/if}
    <div class="flex min-w-0 items-center justify-between gap-2">
      <span class="truncate text-sm font-medium text-foreground">{node.label}</span>
      {#if node.kind === 'bucket'}
        {const issues = $derived(node.data.issueCount ?? 0)}
        <StatusBadge tone={bucketIssueTone(issues, node.tone)}>
          {issues ? countLabel(issues, 'issue') : 'Healthy'}
        </StatusBadge>
      {:else}
        <SignalBadge {signal} {status} />
      {/if}
    </div>
    {#if node.kind === 'bucket'}
      <span class="truncate">
        {countLabel(node.data.replicaCount ?? 0, 'replica')} ·
        {countLabel(node.data.providerIDs?.length ?? 0, 'provider')}
      </span>
    {:else if node.kind === 'data-set'}
      <span class="truncate">{dataSetDisplayLabel(node.data)}</span>
      {#if status === 'available'}
        <span class="truncate">
          Pieces:
          {activePiecesValue({
            active_piece_count: node.data.activePieceCount,
            has_active_pieces: node.data.hasActivePieces,
          })}
        </span>
      {:else}
        {const details = $derived(signalReasons(signal))}
        <span
          class={cn(
            'truncate',
            node.tone === 'danger' && 'text-status-danger',
            node.tone === 'warning' && 'text-status-warning'
          )}
        >
          {details[0] ?? (signal ? freshnessLabel(signal.freshness) : 'No state recorded')}{details.length > 1
            ? ` (+${details.length - 1})`
            : ''}
        </span>
      {/if}
    {:else}
      {const registry = $derived(providerRegistryLabel(node.data.providerID ?? ''))}
      {#if node.data.location}
        <Tooltip.Root>
          <Tooltip.Trigger>
            {#snippet child({ props })}
              <span {...props} class="truncate">
                {[node.label !== registry && registry, node.data.location].filter(Boolean).join(' · ')}
              </span>
            {/snippet}
          </Tooltip.Trigger>
          <Tooltip.Content role="tooltip">Provider-declared location</Tooltip.Content>
        </Tooltip.Root>
      {:else if node.label !== registry}
        <span class="truncate">{registry}</span>
      {/if}
      <div class="flex min-w-0 items-center gap-1.5">
        <HugeiconsIcon icon={DashboardSpeed01Icon} class="size-3.5 shrink-0" aria-hidden="true" />
        <UploadSpeedText test={node.data.uploadSpeedTest} />
      </div>
    {/if}
  </div>
{/if}
