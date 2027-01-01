<script lang="ts">
  import { Skeleton } from '$lib/components/ui/skeleton/index.js'
  import DataTableFrame from './DataTableFrame.svelte'

  let { rows = 6 }: { rows?: number } = $props()
</script>

<DataTableFrame class="p-4">
  <div role="status" aria-label="Loading" class="flex flex-col gap-3">
    {#each { length: rows }}
      <Skeleton class="h-8 w-full" />
    {/each}
  </div>
</DataTableFrame>
