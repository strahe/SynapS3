<script lang="ts">
  import type { Snippet } from 'svelte'
  import { cn } from '$lib/utils'

  let { class: className, children }: { class?: string; children: Snippet } = $props()
</script>

<div class="@container min-w-0">
  <dl class={cn('grid grid-cols-1 gap-x-6 gap-y-4 text-sm @sm:grid-cols-2 @xl:grid-cols-3', className)}>
    {@render children()}
  </dl>
</div>
