<script lang="ts">
  import { ArrowRight01Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import type { Snippet } from 'svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Collapsible from '$lib/components/ui/collapsible/index.js'

  let { title, children }: { title: string; children: Snippet } = $props()
</script>

<Collapsible.Root class="flex min-w-0 flex-col gap-3">
  <Collapsible.Trigger>
    {#snippet child({ props })}
      <Button {...props} variant="ghost" size="sm" class="-ml-2 w-fit aria-expanded:*:[svg]:rotate-90">
        <HugeiconsIcon
          icon={ArrowRight01Icon}
          strokeWidth={2}
          data-icon="inline-start"
          class="transition-transform"
          aria-hidden="true"
        />
        {title}
      </Button>
    {/snippet}
  </Collapsible.Trigger>
  <Collapsible.Content>{@render children()}</Collapsible.Content>
</Collapsible.Root>
