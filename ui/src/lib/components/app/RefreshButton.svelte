<script lang="ts">
  import { RefreshCwIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Tooltip from '$lib/components/ui/tooltip/index.js'
  import { cn } from '$lib/utils'

  let {
    onClick,
    refreshing = false,
    disabled = false,
  }: { onClick: () => void; refreshing?: boolean; disabled?: boolean } = $props()
</script>

<Tooltip.Root>
  <Tooltip.Trigger onclick={onClick}>
    {#snippet child({ props })}
      <Button {...props} variant="outline" size="icon-sm" aria-label="Refresh" aria-busy={refreshing} {disabled}>
        <HugeiconsIcon
          icon={RefreshCwIcon}
          strokeWidth={2}
          class={cn(refreshing && 'animate-spin')}
          aria-hidden="true"
        />
      </Button>
    {/snippet}
  </Tooltip.Trigger>
  <Tooltip.Content role="tooltip">Refresh</Tooltip.Content>
</Tooltip.Root>
