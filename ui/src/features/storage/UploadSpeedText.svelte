<script lang="ts">
  import type { ProviderUploadSpeedTest } from '@/api/client'
  import {
    providerUploadSampleSize,
    providerUploadSpeedLabel,
    providerUploadSpeedLastSuccessLabel,
    providerUploadSpeedShortLabel,
  } from '@/lib/provider-upload-speed'
  import { timeAgo } from '@/lib/utils'
  import * as Tooltip from '$lib/components/ui/tooltip/index.js'

  let {
    test,
    testing = false,
    hideUntested = false,
  }: {
    test?: ProviderUploadSpeedTest
    testing?: boolean
    hideUntested?: boolean
  } = $props()

  const label = $derived(
    providerUploadSpeedShortLabel(testing ? { ...test, state: 'testing', sample_bytes: test?.sample_bytes ?? 0 } : test)
  )
  const details = $derived.by(() => {
    if (!test || testing) return ''
    const full = providerUploadSpeedLabel(test)
    const last = providerUploadSpeedLastSuccessLabel(test)
    return [
      full !== label ? full : undefined,
      test.tested_at && `Tested ${timeAgo(test.tested_at)} with ${providerUploadSampleSize(test)}`,
      last && test.last_success && `${last} · ${timeAgo(test.last_success.tested_at)} (reference)`,
    ]
      .filter(Boolean)
      .join(' · ')
  })
</script>

{#if details}
  <Tooltip.Root>
    <Tooltip.Trigger>
      {#snippet child({ props })}
        <span {...props} class="min-w-0 truncate tabular-nums">{label}</span>
      {/snippet}
    </Tooltip.Trigger>
    <Tooltip.Content role="tooltip">{details}</Tooltip.Content>
  </Tooltip.Root>
{:else if test || testing || !hideUntested}
  <span class="min-w-0 truncate tabular-nums">{label}</span>
{/if}
