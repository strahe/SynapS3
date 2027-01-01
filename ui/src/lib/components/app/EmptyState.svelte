<script lang="ts">
  import type { Snippet } from 'svelte'
  import * as Empty from '$lib/components/ui/empty/index.js'
  import { cn } from '$lib/utils'

  let {
    icon,
    title,
    description,
    action,
    bordered = true,
    class: className,
  }: {
    icon: Snippet
    title: string | Snippet
    description?: string | Snippet
    action?: Snippet
    bordered?: boolean
    class?: string
  } = $props()
</script>

<Empty.Root class={cn('min-h-56', bordered && 'border border-solid', className)}>
  <Empty.Header>
    <Empty.Media variant="icon">{@render icon()}</Empty.Media>
    <Empty.Title>
      {#if typeof title === 'string'}
        {title}
      {:else}
        {@render title()}
      {/if}
    </Empty.Title>
    {#if description}
      <Empty.Description>
        {#if typeof description === 'string'}
          {description}
        {:else}
          {@render description()}
        {/if}
      </Empty.Description>
    {/if}
  </Empty.Header>
  {#if action}
    <Empty.Content>{@render action()}</Empty.Content>
  {/if}
</Empty.Root>
