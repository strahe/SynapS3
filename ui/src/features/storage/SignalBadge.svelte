<script lang="ts">
  import type { ObservabilitySignal, ObservabilityStatus } from '@/api/client'
  import { observabilityStatusLabel, observabilityStatusTone } from '@/lib/storage-topology'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import * as Tooltip from '$lib/components/ui/tooltip/index.js'
  import { checkedLabel, signalReasons } from './view'

  let { status, signal }: { status: ObservabilityStatus; signal?: ObservabilitySignal } = $props()
  const details = $derived(
    signalReasons(signal).join(' · ') || (signal && !signal.freshness.last_checked_at ? checkedLabel(signal) : '')
  )
</script>

{#snippet badge()}
  <StatusBadge tone={observabilityStatusTone(status)}>{observabilityStatusLabel(status)}</StatusBadge>
{/snippet}

{#if details}
  <Tooltip.Root>
    <Tooltip.Trigger>
      {#snippet child({ props })}
        <span {...props} class="inline-flex">{@render badge()}</span>
      {/snippet}
    </Tooltip.Trigger>
    <Tooltip.Content role="tooltip" class="max-w-72">{details}</Tooltip.Content>
  </Tooltip.Root>
{:else}
  {@render badge()}
{/if}
