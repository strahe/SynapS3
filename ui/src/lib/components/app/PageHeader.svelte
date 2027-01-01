<script lang="ts">
  import type { Snippet } from 'svelte'
  import { cn } from '$lib/utils'

  let {
    title,
    description,
    meta,
    actions,
    children,
    class: className,
  }: {
    title: string | Snippet
    description?: string | Snippet
    meta?: Snippet
    actions?: Snippet
    children?: Snippet
    class?: string
  } = $props()
</script>

<div class={cn('flex flex-col gap-3 sm:flex-row sm:items-start sm:justify-between', className)}>
  <div class="min-w-0">
    <div class="flex min-w-0 flex-wrap items-center gap-2">
      <h1 tabindex="-1" class="truncate text-xl font-semibold outline-none">
        {#if typeof title === 'string'}
          {title}
        {:else}
          {@render title()}
        {/if}
      </h1>
      {@render meta?.()}
    </div>
    {#if description}
      <div class="mt-1 text-xs text-muted-foreground">
        {#if typeof description === 'string'}
          {description}
        {:else}
          {@render description()}
        {/if}
      </div>
    {/if}
    {@render children?.()}
  </div>
  {#if actions}
    <div class="flex shrink-0 flex-wrap items-center gap-2">{@render actions()}</div>
  {/if}
</div>
