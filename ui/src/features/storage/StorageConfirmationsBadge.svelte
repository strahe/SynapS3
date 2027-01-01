<script lang="ts">
  import { href } from '@/app/router.svelte'
  import { storageConfirmationTasksSearch } from '@/lib/storage-confirmation-attention'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'

  let { count }: { count: number } = $props()
  const label = $derived(count === 1 ? '1 stopped batch' : `${count} stopped batches`)
</script>

{#if count > 0}
  <a href={href('/tasks', storageConfirmationTasksSearch)} aria-label={`Open ${label} in Tasks`}>
    <StatusBadge tone="danger">{label}</StatusBadge>
  </a>
{/if}
