<script lang="ts">
  import type { ObjectLocation } from '@/api/client'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'

  let { location }: { location: ObjectLocation } = $props()
</script>

{#if location.cache || location.filecoin}
  <div class="flex min-w-0 flex-wrap gap-1">
    {#if location.cache}
      <StatusBadge tone="info">Cache</StatusBadge>
    {/if}
    {#if location.filecoin}
      <StatusBadge tone="success">Filecoin</StatusBadge>
    {/if}
  </div>
{:else}
  <StatusBadge tone="neutral">None</StatusBadge>
{/if}
