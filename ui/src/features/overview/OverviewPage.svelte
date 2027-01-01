<script lang="ts">
  import {
    ArrowRight01Icon,
    CheckmarkCircle02Icon,
    CpuIcon,
    Database01Icon,
    File01Icon,
    HardDriveIcon,
  } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon, type IconSvgElement } from '@hugeicons/svelte'
  import { createQuery } from '@tanstack/svelte-query'
  import { href } from '@/app/router.svelte'
  import { errorMessage } from '@/lib/errors'
  import {
    type AttentionDisplayRow,
    attentionDisplayRows,
    overviewPipelineRows,
    workerHealthRows,
  } from '@/lib/overview'
  import { formatBytes, formatDuration, formatNumber } from '@/lib/utils'
  import { queries } from '@/queries'
  import PageError from '$lib/components/app/PageError.svelte'
  import PageHeader from '$lib/components/app/PageHeader.svelte'
  import PageLoading from '$lib/components/app/PageLoading.svelte'
  import RefreshButton from '$lib/components/app/RefreshButton.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import * as Card from '$lib/components/ui/card/index.js'
  import Monitoring from './Monitoring.svelte'
  import StorageHealth from './StorageHealth.svelte'

  const overview = createQuery(() => queries.overview())
  const monitoring = createQuery(() => queries.monitoring())
  const data = $derived(overview.data)
  const available = $derived(data && !overview.isError ? data : undefined)
  const attention = $derived(
    available
      ? attentionDisplayRows({
          objects: available.objects.attention ?? { needs_attention: 0, unavailable: 0 },
          tasks: available.tasks.attention ?? { failed: 0, storage_confirmations: 0 },
        })
      : []
  )
  const pipeline = $derived(overviewPipelineRows(available?.tasks.active_pipeline ?? []))
  const workers = $derived(workerHealthRows(available?.workers ?? {}))
  const cache = $derived(available?.cache)
  const cachePercent = $derived(cache?.max_bytes ? (cache.used_bytes / cache.max_bytes) * 100 : 0)

  function refresh() {
    void overview.refetch()
    void monitoring.refetch()
  }

  function destination(row: AttentionDisplayRow) {
    return row.target === 'tasks' ? href('/tasks', { status: row.taskStatus, type: row.taskType }) : '/buckets'
  }
</script>

{#snippet stat(icon: IconSvgElement, label: string, value: string, sub?: string, link?: boolean)}
  <Card.Root class="h-full">
    <Card.Content>
      <div class="flex items-center gap-2 text-muted-foreground">
        <HugeiconsIcon {icon} size={16} aria-hidden="true" />
        <span>{label}</span>
        {#if link}
          <HugeiconsIcon icon={ArrowRight01Icon} size={16} class="ml-auto" aria-hidden="true" />
        {/if}
      </div>
      <div class="mt-2 text-xl font-semibold tabular-nums sm:text-2xl">{value}</div>
      {#if sub}
        <div class="mt-1 text-xs text-muted-foreground">{sub}</div>
      {/if}
    </Card.Content>
  </Card.Root>
{/snippet}

<div class="flex flex-col gap-6 p-4 sm:p-6">
  <PageHeader title="Overview">
    {#snippet actions()}
      <RefreshButton onClick={refresh} refreshing={overview.isFetching || monitoring.isFetching} />
    {/snippet}
  </PageHeader>
  {#if available}
    <div class="grid grid-cols-2 gap-4 lg:grid-cols-4">
      <a href="/buckets" class="rounded-lg focus-visible:ring-2 focus-visible:ring-ring">
        {@render stat(Database01Icon, 'Buckets', formatNumber(available.buckets.total), undefined, true)}
      </a>
      {@render stat(File01Icon, 'Objects', formatNumber(available.objects.total))}
      {@render stat(HardDriveIcon, 'Stored data', formatBytes(available.objects.total_size_bytes))}
      {@render stat(
        CpuIcon,
        'Cache',
        cachePercent.toFixed(1) + '%',
        formatBytes(available.cache.used_bytes) + ' / ' + formatBytes(available.cache.max_bytes)
      )}
    </div>

    <StorageHealth health={available.filecoin_storage_health} />

    <div class="grid gap-4 lg:grid-cols-2">
      <Card.Root>
        <Card.Header><Card.Title>Attention needed</Card.Title></Card.Header>
        <Card.Content class="flex flex-col gap-2">
          {#each attention as row (row.key)}
            <a
              href={destination(row)}
              class="flex items-center justify-between gap-3 rounded-md border px-3 py-2 hover:bg-muted focus-visible:ring-2 focus-visible:ring-ring"
              aria-label={row.label + ': ' + formatNumber(row.value)}
            >
              <span class="truncate">{row.label}</span>
              <span class="flex items-center gap-2">
                <StatusBadge tone={row.tone}>{formatNumber(row.value)}</StatusBadge>
                <HugeiconsIcon icon={ArrowRight01Icon} size={16} aria-hidden="true" />
              </span>
            </a>
          {:else}
            <div class="flex min-h-24 items-center justify-center gap-2 text-muted-foreground">
              <HugeiconsIcon icon={CheckmarkCircle02Icon} size={16} class="text-status-success" aria-hidden="true" />
              Nothing needs attention
            </div>
          {/each}
        </Card.Content>
      </Card.Root>

      <Card.Root>
        <Card.Header><Card.Title>Active task pipeline</Card.Title></Card.Header>
        <Card.Content>
          {#if pipeline.some((row) => row.total > 0)}
            {#await import('./Pipeline.svelte')}
              <div class="h-60" role="status">Loading…</div>
            {:then chart}
              <chart.default rows={pipeline} />
            {:catch}
              <PageError title="Could not load the task chart." reload class="mb-3" />
              <dl class="grid grid-cols-[1fr_auto] gap-2">
                {#each pipeline as row (row.key)}
                  <dt>{row.label}</dt>
                  <dd>Pending {formatNumber(row.pending)} · Running {formatNumber(row.running)}</dd>
                {/each}
              </dl>
            {/await}
          {:else}
            <div class="flex min-h-24 items-center justify-center text-muted-foreground">No active tasks</div>
          {/if}
        </Card.Content>
      </Card.Root>
    </div>
  {:else if overview.isLoading}
    <PageLoading />
  {:else}
    <PageError
      title="Could not load overview"
      description={errorMessage(overview.error)}
      onRetry={() => void overview.refetch()}
      retrying={overview.isFetching}
    />
  {/if}

  <Monitoring
    data={monitoring.data}
    loading={monitoring.isLoading}
    failed={monitoring.isError}
    refreshing={monitoring.isFetching}
    updatedAt={monitoring.dataUpdatedAt}
    onRetry={() => void monitoring.refetch()}
  />

  {#if available}
    <div class="grid gap-4 lg:grid-cols-2">
      <Card.Root>
        <Card.Header><Card.Title>Worker health</Card.Title></Card.Header>
        <Card.Content class="flex flex-col gap-2">
          {#each workers as worker (worker.key)}
            <div class="flex items-center justify-between gap-2">
              <span>{worker.label}</span>
              <StatusBadge tone={worker.healthy ? 'success' : 'danger'}>
                {worker.healthy ? 'Healthy' : 'Unhealthy'}
              </StatusBadge>
            </div>
          {:else}
            <span class="text-muted-foreground">No workers registered</span>
          {/each}
        </Card.Content>
      </Card.Root>
      <Card.Root>
        <Card.Header><Card.Title>System info</Card.Title></Card.Header>
        <Card.Content>
          <dl
            class="grid grid-cols-[auto_1fr] gap-x-3 gap-y-2 text-right [&>dt]:text-left [&>dt]:text-muted-foreground"
          >
            <dt>Version</dt>
            <dd class="font-mono">{available.system.version}</dd>
            <dt>Commit</dt>
            <dd class="font-mono">{available.system.commit.slice(0, 8)}</dd>
            <dt>Uptime</dt>
            <dd>{formatDuration(available.system.uptime_seconds)}</dd>
          </dl>
        </Card.Content>
      </Card.Root>
    </div>
  {/if}
</div>
