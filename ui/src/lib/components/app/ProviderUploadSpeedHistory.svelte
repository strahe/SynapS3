<script lang="ts">
  import type { ProviderUploadSpeedTest } from '@/api/client'
  import { providerUploadSpeedLastSuccessLabel } from '@/lib/provider-upload-speed'
  import { timeAgo } from '@/lib/utils'

  let { test }: { test?: ProviderUploadSpeedTest } = $props()
  const label = $derived(providerUploadSpeedLastSuccessLabel(test))
  const testedAt = $derived(test?.last_success?.tested_at)
</script>

{#if label && testedAt}
  <span class="block text-xs text-muted-foreground">
    {label} · <time datetime={testedAt} title={new Date(testedAt).toLocaleString()}>{timeAgo(testedAt)}</time>
    (reference)
  </span>
{/if}
