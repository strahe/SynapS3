<script lang="ts">
  import type { ProviderReplacementProgress } from '@/api/client'
  import { providerReplacementProgressView } from '@/lib/provider-replacement-progress'
  import { Progress } from '$lib/components/ui/progress/index.js'
  import { cn } from '$lib/utils'

  let {
    progress,
    statusMessage,
    compact = false,
  }: {
    progress: ProviderReplacementProgress
    statusMessage?: string
    compact?: boolean
  } = $props()

  const view = $derived(providerReplacementProgressView(progress, statusMessage))
</script>

<div class={cn('flex min-w-0 flex-col text-xs text-muted-foreground', compact ? 'w-56 max-w-full gap-1' : 'gap-2')}>
  <Progress
    value={view.value}
    aria-label={view.indeterminate ? view.summary : 'Provider replacement progress'}
    class={cn(
      !compact && 'h-1.5',
      view.indeterminate &&
        '[&_[data-slot=progress-indicator]]:w-1/3 [&_[data-slot=progress-indicator]]:flex-none [&_[data-slot=progress-indicator]]:transform-none! motion-safe:[&_[data-slot=progress-indicator]]:animate-pulse'
    )}
  />
  <span class={cn(compact && 'truncate')}>{view.summary}</span>
  {#if view.activity}
    <span class={cn(compact && 'truncate')}>{view.activity}</span>
  {/if}
</div>
