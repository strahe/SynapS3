<script lang="ts">
  import type { Snippet } from 'svelte'
  import { ScrollArea } from '$lib/components/ui/scroll-area/index.js'
  import * as Tooltip from '$lib/components/ui/tooltip/index.js'

  let { children, viewportRef = $bindable(null) }: { children: Snippet; viewportRef?: HTMLElement | null } = $props()
</script>

<ScrollArea bind:viewportRef class="min-h-0 flex-1">
  <div class="@container flex flex-col gap-6 p-4">
    <Tooltip.Provider>{@render children()}</Tooltip.Provider>
  </div>
</ScrollArea>
