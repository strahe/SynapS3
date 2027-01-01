<script lang="ts" module>
  import type { UploadTransferProgress } from '@/api/client'

  function clampPercent(percent: number) {
    return Math.max(0, Math.min(100, percent))
  }

  export function uploadProgressPercent(progress?: UploadTransferProgress) {
    if (!progress || progress.done || typeof progress.percent !== 'number') return null
    return clampPercent(progress.percent)
  }
</script>

<script lang="ts">
  import type { Snippet } from 'svelte'
  import { cn } from '$lib/utils'

  let { percent, compact = false, children }: { percent: number; compact?: boolean; children: Snippet } = $props()
  const value = $derived(clampPercent(percent))
</script>

<span
  class={cn('relative inline-flex shrink-0 items-center justify-center rounded-full', compact ? 'size-4.5' : 'size-6')}
  style:background={`conic-gradient(var(--status-info) ${value}%, var(--muted) 0)`}
  role="progressbar"
  aria-label="Upload progress"
  aria-valuemin={0}
  aria-valuemax={100}
  aria-valuenow={value}
>
  <span class={cn('absolute rounded-full bg-background', compact ? 'inset-0.75' : 'inset-1')}></span>
  <span class="relative inline-flex items-center justify-center">{@render children()}</span>
</span>
