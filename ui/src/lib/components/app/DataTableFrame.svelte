<script lang="ts">
  import type { Snippet } from 'svelte'
  import { cn } from '$lib/utils'

  let {
    ref = $bindable(null),
    class: className,
    children,
  }: { ref?: HTMLDivElement | null; class?: string; children: Snippet } = $props()
</script>

<div bind:this={ref} class={cn('min-w-0 overflow-hidden rounded-lg border', className)}>
  {@render children()}
</div>
