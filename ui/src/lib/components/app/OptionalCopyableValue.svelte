<script lang="ts">
  import CopyableValue from './CopyableValue.svelte'

  let {
    label,
    value,
    linkHref,
    maxLength = 24,
  }: {
    label: string
    value?: string | null
    linkHref?: string
    maxLength?: number
  } = $props()
</script>

{#if value && value !== '—'}
  <CopyableValue {label} {value} monospace {maxLength} {linkHref} external={Boolean(linkHref)} />
{:else}
  <span class="font-mono text-xs">—</span>
{/if}
