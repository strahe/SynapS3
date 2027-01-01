<script lang="ts">
  import { Skeleton } from '$lib/components/ui/skeleton/index.js'
  import { cn } from '$lib/utils'

  let { class: className }: { class?: string } = $props()
</script>

<div role="status" aria-label="Loading" class={cn('flex flex-col gap-4', className)}>
  <div class="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
    {#each { length: 4 }}
      <Skeleton class="h-24" />
    {/each}
  </div>
  <Skeleton class="h-64" />
</div>
