<script lang="ts">
  import { InformationCircleIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import type { MonitoringData } from '@/api/client'
  import { formatMonitoringBytes, formatMonitoringTime } from '@/lib/monitoring'
  import { buttonVariants } from '$lib/components/ui/button/index.js'
  import * as Popover from '$lib/components/ui/popover/index.js'

  let { data, trafficScope: scope }: { data?: MonitoringData; trafficScope?: 'client' | 'storage' } = $props()
  const label = $derived(scope ? 'Traffic details' : 'Process details')
  const totals = $derived(scope ? data?.totals[scope] : undefined)
</script>

<Popover.Root>
  <Popover.Trigger
    class={buttonVariants({ variant: 'ghost', size: 'icon-xs' })}
    disabled={!data}
    aria-label={label}
    title={label}
  >
    <HugeiconsIcon icon={InformationCircleIcon} aria-hidden="true" />
  </Popover.Trigger>
  <Popover.Content align="end" class="w-64" aria-label={label}>
    {#if data}
      <Popover.Header>
        <Popover.Title>
          {scope === 'client'
            ? 'S3 and Admin object transfers.'
            : scope === 'storage'
              ? 'Transfers with storage providers.'
              : 'CPU and resident memory for the SynapS3 process.'}
        </Popover.Title>
        <Popover.Description>Last hour · 15s samples</Popover.Description>
      </Popover.Header>
      <dl class="grid grid-cols-[auto_1fr] gap-2 text-right tabular-nums [&>dt]:text-left">
        <dt>Collected since</dt>
        <dd>{formatMonitoringTime(data.started_at)}</dd>
        <dt>Last sample</dt>
        <dd>{data.sampled_at ? formatMonitoringTime(data.sampled_at, true) : '—'}</dd>
        {#if totals}
          <dt class="col-span-2 text-muted-foreground">Since startup</dt>
          <dt>Upload</dt>
          <dd>{formatMonitoringBytes(totals.upload_bytes)}</dd>
          <dt>Download</dt>
          <dd>{formatMonitoringBytes(totals.download_bytes)}</dd>
        {/if}
      </dl>
    {/if}
  </Popover.Content>
</Popover.Root>
