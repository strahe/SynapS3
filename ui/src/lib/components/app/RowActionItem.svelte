<script lang="ts">
  import type { ComponentProps } from 'svelte'
  import * as DropdownMenu from '$lib/components/ui/dropdown-menu/index.js'

  let {
    disabledReason,
    disabled,
    href,
    download,
    children,
    ...itemProps
  }: ComponentProps<typeof DropdownMenu.Item> & {
    disabledReason?: string
    href?: string
    download?: string | boolean
  } = $props()

  const unavailable = $derived(disabled || Boolean(disabledReason))
</script>

{#if href && !unavailable}
  <DropdownMenu.Item {...itemProps}>
    {#snippet child({ props })}
      <a {...props} {href} {download}>{@render children?.()}</a>
    {/snippet}
  </DropdownMenu.Item>
{:else}
  <DropdownMenu.Item {...itemProps} disabled={unavailable}>
    {#if disabledReason}
      <span class="flex min-w-0 flex-col gap-0.5">
        <span class="flex items-center gap-2">{@render children?.()}</span>
        <span class="max-w-56 text-xs text-muted-foreground">{disabledReason}</span>
      </span>
    {:else}
      {@render children?.()}
    {/if}
  </DropdownMenu.Item>
{/if}
