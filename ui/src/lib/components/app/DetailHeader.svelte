<script lang="ts">
  import type { Snippet } from 'svelte'
  import * as Sheet from '$lib/components/ui/sheet/index.js'

  let {
    titleRef = $bindable(null),
    kind,
    title,
    badge,
    subtitle,
    actions,
  }: {
    titleRef?: HTMLElement | null
    kind: string
    title: string | Snippet
    badge?: Snippet
    subtitle?: string | Snippet
    actions?: Snippet
  } = $props()
</script>

<Sheet.Header class="gap-1 border-b p-4 pr-12">
  <p class="text-xs font-medium text-muted-foreground">{kind}</p>
  <div class="flex min-w-0 items-center gap-2">
    <Sheet.Title bind:ref={titleRef} tabindex={-1} class="min-w-0 truncate outline-none">
      {#if typeof title === 'string'}
        {title}
      {:else}
        {@render title()}
      {/if}
    </Sheet.Title>
    {@render badge?.()}
  </div>
  {#if subtitle}
    <Sheet.Description class="wrap-break-word">
      {#if typeof subtitle === 'string'}
        {subtitle}
      {:else}
        {@render subtitle()}
      {/if}
    </Sheet.Description>
  {:else}
    <Sheet.Description class="sr-only">{kind} details</Sheet.Description>
  {/if}
  {#if actions}
    <div class="mt-3 flex flex-wrap gap-2">{@render actions()}</div>
  {/if}
</Sheet.Header>
