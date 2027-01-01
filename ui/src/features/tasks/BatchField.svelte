<script lang="ts">
  import type { Snippet } from 'svelte'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'

  let {
    label,
    value,
    children,
  }: {
    label: string
    value?: string
    children?: Snippet
  } = $props()
</script>

<div class="grid grid-cols-[6rem_minmax(0,1fr)] gap-2 whitespace-normal">
  <dt class="text-muted-foreground">{label}</dt>
  <dd class="min-w-0">
    {#if children}
      {@render children()}
    {:else if value}
      <CopyableValue {label} {value} monospace maxLength={48} />
    {:else}
      <span class="text-muted-foreground">Not recorded</span>
    {/if}
  </dd>
</div>
