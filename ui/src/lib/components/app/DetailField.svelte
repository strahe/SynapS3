<script lang="ts">
  import type { Snippet } from 'svelte'
  import { cn } from '$lib/utils'

  let {
    label,
    action,
    wide = false,
    class: className,
    children,
  }: {
    label: string
    action?: Snippet
    wide?: boolean
    class?: string
    children: Snippet
  } = $props()
</script>

<div class={cn('min-w-0', wide && 'col-span-full', className)}>
  <dt class="flex min-h-5 items-center gap-1 text-xs text-muted-foreground">
    {label}
    {@render action?.()}
  </dt>
  <dd class="mt-1 min-w-0 wrap-break-word">{@render children()}</dd>
</div>
