<script lang="ts">
  import type { BucketStorageHealthSummary } from '@/api/client'
  import {
    bucketStorageHealthLabel,
    bucketStorageHealthStatusTone,
    bucketStorageHealthTitle,
  } from '@/lib/bucket-storage-health'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'

  let { health }: { health: BucketStorageHealthSummary } = $props()
</script>

<span class="inline-flex" title={bucketStorageHealthTitle(health)}>
  <StatusBadge tone={bucketStorageHealthStatusTone(health)}>{bucketStorageHealthLabel(health)}</StatusBadge>
</span>
