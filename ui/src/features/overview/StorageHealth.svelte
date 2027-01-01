<script lang="ts">
  import type { OverviewFilecoinStorageHealth } from '@/api/client'
  import {
    filecoinStorageHealthCheckedLabel,
    filecoinStorageHealthCounts,
    filecoinStorageHealthDisplayLevel,
    filecoinStorageHealthLevelTone,
    filecoinStorageHealthPartialErrorRows,
    filecoinStorageHealthReadyPercent,
    filecoinStorageHealthStatusLabel,
  } from '@/lib/overview'
  import { cn, formatNumber } from '@/lib/utils'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import * as Card from '$lib/components/ui/card/index.js'
  import { Progress } from '$lib/components/ui/progress/index.js'

  let { health }: { health: OverviewFilecoinStorageHealth } = $props()
  const colors = { success: 'text-status-success', warning: 'text-status-warning', danger: 'text-status-danger' }
  const providers = $derived(filecoinStorageHealthCounts(health.providers))
  const datasets = $derived(filecoinStorageHealthCounts(health.data_sets))
  const readyPercent = $derived(datasets && filecoinStorageHealthReadyPercent(datasets.available, datasets.total))
  const tone = $derived(filecoinStorageHealthLevelTone(filecoinStorageHealthDisplayLevel(health)))
  const errors = $derived(filecoinStorageHealthPartialErrorRows(health.partial_errors ?? {}))
  function count(n: number | undefined) {
    return n == null ? '—' : formatNumber(n)
  }
</script>

<Card.Root size="sm">
  <Card.Content class="grid min-w-0 items-center gap-5 lg:grid-cols-2">
    <div class="grid min-w-0 gap-2">
      <div class="flex items-baseline justify-between gap-2">
        <Card.Title>Storage health</Card.Title>
        <span class={cn('font-medium', colors[tone])}>{filecoinStorageHealthStatusLabel(health)}</span>
      </div>
      <div class="flex items-center gap-3">
        <span class="text-muted-foreground">Data sets</span>
        <span class="font-medium">{count(datasets?.available)} / {count(datasets?.total)} ready</span>
        <span class="ml-auto font-medium">{readyPercent == null ? '—' : readyPercent + '%'}</span>
      </div>
      <div class={colors[tone]}>
        <Progress
          aria-label="Data set readiness"
          value={readyPercent}
          class="[&_[data-slot=progress-indicator]]:bg-current"
        />
      </div>
    </div>
    <div class="grid gap-2">
      <div class="flex gap-2">
        <span class="text-muted-foreground">Providers</span>
        <span class="font-medium">{count(providers?.available)} / {count(providers?.total)} available</span>
      </div>
      <div class="flex flex-wrap gap-x-3 gap-y-1 text-muted-foreground">
        <span>Data set states</span>
        <span class={{ 'text-status-danger': datasets?.unavailable }}>
          Unavailable <b class="font-medium text-foreground">{count(datasets?.unavailable)}</b>
        </span>
        <span>Degraded <b class="font-medium text-foreground">{count(datasets?.degraded)}</b></span>
        <span>Unknown <b class="font-medium text-foreground">{count(datasets?.unknown)}</b></span>
        <span class="sm:ml-auto">
          Last checked <b class="font-medium text-foreground">{filecoinStorageHealthCheckedLabel(health)}</b>
        </span>
      </div>
    </div>
    {#if errors.length}
      <div class="flex flex-wrap gap-1 lg:col-span-2">
        {#each errors as item (item.key)}
          <StatusBadge tone="warning">{item.label}</StatusBadge>
        {/each}
      </div>
    {/if}
  </Card.Content>
</Card.Root>
