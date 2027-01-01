<script lang="ts">
  import { RefreshCwIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import type { Snippet } from 'svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'
  import Banner from './Banner.svelte'

  let {
    title,
    description,
    onRetry,
    retrying = false,
    class: className,
  }: {
    title: string | Snippet
    description?: string | Snippet | null
    onRetry?: () => void
    retrying?: boolean
    class?: string
  } = $props()
</script>

<Banner tone="danger" {title} class={className}>
  {#if description || onRetry}
    <div class="flex flex-col items-start gap-3">
      {#if typeof description === 'string'}
        {description}
      {:else}
        {@render description?.()}
      {/if}
      {#if onRetry}
        <Button variant="outline" size="sm" onclick={onRetry} disabled={retrying}>
          {#if retrying}
            <Spinner data-icon="inline-start" aria-hidden="true" />
          {:else}
            <HugeiconsIcon icon={RefreshCwIcon} strokeWidth={2} data-icon="inline-start" aria-hidden="true" />
          {/if}
          Retry
        </Button>
      {/if}
    </div>
  {/if}
</Banner>
