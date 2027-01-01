<script lang="ts">
  import { ArrowRight01Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Tooltip from '$lib/components/ui/tooltip/index.js'

  let { label, onClick }: { label: string; onClick: () => void } = $props()
</script>

<Tooltip.Root>
  <Tooltip.Trigger onclick={onClick}>
    {#snippet child({ props })}
      <Button {...props} variant="ghost" size="icon-xs" aria-label={`Details for ${label}`}>
        <HugeiconsIcon icon={ArrowRight01Icon} strokeWidth={2} aria-hidden="true" />
      </Button>
    {/snippet}
  </Tooltip.Trigger>
  <Tooltip.Content role="tooltip">Details</Tooltip.Content>
</Tooltip.Root>
