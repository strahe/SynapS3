<script lang="ts">
  import type { Snippet } from 'svelte'
  import { cn } from '$lib/utils'

  let { class: className, children }: { class?: string; children: Snippet } = $props()
</script>

<span class={cn('mt-0.5 block text-xs text-muted-foreground', className)}>{@render children()}</span>
