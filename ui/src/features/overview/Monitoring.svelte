<script lang="ts">
  import type { MonitoringData, MonitoringStatus } from '@/api/client'
  import {
    formatMonitoringCPU,
    formatMonitoringRate,
    monitoringChartPoints,
    monitoringExpiresAt,
    monitoringStatusLabel,
  } from '@/lib/monitoring'
  import { formatBytes } from '@/lib/utils'
  import Banner from '$lib/components/app/Banner.svelte'
  import PageError from '$lib/components/app/PageError.svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Card from '$lib/components/ui/card/index.js'
  import { Skeleton } from '$lib/components/ui/skeleton/index.js'
  import * as Tabs from '$lib/components/ui/tabs/index.js'
  import MonitoringDetails from './MonitoringDetails.svelte'
  import type { Series } from './Trend.svelte'

  let {
    data,
    loading,
    failed,
    refreshing,
    updatedAt,
    onRetry,
  }: {
    data?: MonitoringData
    loading: boolean
    failed: boolean
    refreshing: boolean
    updatedAt: number
    onRetry: () => void
  } = $props()
  let scope = $state<'client' | 'storage'>('client')
  const resources = [
    {
      series: [{ key: 'cpu_cores', label: 'CPU', color: 'var(--series-primary)' }],
      metric: 'cpu',
      format: formatMonitoringCPU,
    },
    {
      series: [{ key: 'rss_bytes', label: 'Memory', color: 'var(--series-secondary)' }],
      metric: 'rss',
      format: (n: number | null) => (n === null ? '—' : formatBytes(n)),
    },
  ] satisfies { series: [Series]; metric: 'cpu' | 'rss'; format: (n: number | null) => string }[]
  const traffic = $derived<Series[]>([
    {
      key: scope === 'client' ? 'client_upload_bytes_per_second' : 'storage_upload_bytes_per_second',
      label: 'Upload',
      color: 'var(--series-primary)',
    },
    {
      key: scope === 'client' ? 'client_download_bytes_per_second' : 'storage_download_bytes_per_second',
      label: 'Download',
      color: 'var(--series-secondary)',
    },
  ])
  const hasData = $derived(Boolean(data))
  const trend = $derived(hasData ? import('./Trend.svelte').catch(() => null) : undefined)
  const rows = $derived(monitoringChartPoints(data?.points ?? []))
  const latest = $derived(rows.at(-1))
  const domain = $derived<[number, number] | null>(
    data ? [Date.parse(data.window_start), Date.parse(data.window_end)] : null
  )
  const expiration = $derived(data ? monitoringExpiresAt(data, updatedAt) : Infinity)
  let stale = $derived(Date.now() > expiration)
  $effect(() => {
    if (!Number.isFinite(expiration)) return
    const timeout = setTimeout(
      () => {
        stale = true
      },
      Math.max(0, expiration - Date.now() + 1)
    )
    return () => clearTimeout(timeout)
  })
</script>

{#snippet plot(
  series: Series[],
  status: MonitoringStatus,
  format: (n: number | null) => string,
  height: number,
  showTime = true
)}
  <div class="relative w-full min-w-0" aria-busy={loading}>
    {#await trend}
      <Skeleton class="w-full" style={`height: ${height}px`} />
    {:then module}
      {#if module && domain}
        <div style:height={`${height}px`}>
          <module.default {rows} {domain} {series} {format} {showTime} />
        </div>
      {:else if loading}
        <Skeleton class="w-full" style={`height: ${height}px`} />
      {/if}
    {/await}
    {#if status !== 'ready' || !rows.some((row) => series.some((item) => row[item.key] !== null))}
      <span
        role="status"
        class="pointer-events-none absolute top-1 right-2 bg-card px-1 text-xs text-muted-foreground only:static"
      >
        {loading ? 'Loading…' : monitoringStatusLabel(status)}
      </span>
    {/if}
  </div>
{/snippet}

{#if !data && !loading}
  <div class="grid gap-4 lg:grid-cols-2">
    {#each ['Process resources', 'Application traffic'] as title (title)}
      <Card.Root>
        <Card.Header><Card.Title>{title}</Card.Title></Card.Header>
        <Card.Content><PageError title="Could not load monitoring" {onRetry} retrying={refreshing} /></Card.Content>
      </Card.Root>
    {/each}
  </div>
{:else}
  {#if failed || stale}
    <Banner tone="warning">
      <div class="flex w-full items-center justify-between gap-2">
        <span>{failed ? 'Could not refresh monitoring' : 'Monitoring is out of date'}</span>
        <Button variant="outline" size="sm" onclick={onRetry} disabled={refreshing}>Retry</Button>
      </div>
    </Banner>
  {/if}
  {#await trend then module}
    {#if module === null}
      <PageError title="Could not load monitoring charts." reload />
    {/if}
  {/await}
  <div class="grid gap-4 lg:grid-cols-2">
    <Card.Root class="min-w-0">
      <Card.Header class="min-h-8 items-center">
        <Card.Title>Process resources</Card.Title>
        <Card.Action class="self-center"><MonitoringDetails {data} /></Card.Action>
      </Card.Header>
      <Card.Content class="flex flex-col gap-4">
        {#each resources as item (item.metric)}
          {const first = $derived(item.series[0])}
          {const state = $derived(data?.status[item.metric] ?? 'collecting')}
          <div class="flex flex-col gap-2">
            <div class="flex min-h-6 items-center justify-between gap-2">
              <span class="text-muted-foreground">{first.label}</span>
              {#if loading}
                <Skeleton class="h-6 w-16" aria-label={'Loading ' + first.label} />
              {:else}
                <span
                  class="font-medium tabular-nums"
                  title={state === 'ready' ? undefined : monitoringStatusLabel(state)}
                >
                  {state === 'ready' ? item.format(latest?.[first.key] ?? null) : '—'}
                </span>
              {/if}
            </div>
            {@render plot(item.series, state, item.format, 90, item.metric === 'rss')}
          </div>
        {/each}
      </Card.Content>
    </Card.Root>
    <Card.Root class="min-w-0">
      <Tabs.Root
        value={scope}
        onValueChange={(value) => (scope = value === 'storage' ? 'storage' : 'client')}
        class="gap-4"
      >
        <Card.Header class="flex min-h-8 flex-wrap items-center justify-between gap-2">
          <Card.Title>Application traffic</Card.Title>
          <div class="flex items-center gap-1">
            <Tabs.List aria-label="Traffic scope">
              <Tabs.Trigger value="client">Client</Tabs.Trigger>
              <Tabs.Trigger value="storage">Storage</Tabs.Trigger>
            </Tabs.List>
            <MonitoringDetails {data} trafficScope={scope} />
          </div>
        </Card.Header>
        <Card.Content>
          <Tabs.Content value={scope} class="flex flex-col gap-4">
            <div class="grid grid-cols-2 gap-4">
              {#each traffic as item (item.key)}
                <div class="flex flex-col gap-1">
                  <span class="flex items-center gap-2 text-muted-foreground">
                    <span class="size-2 rounded-full" style:background={item.color}></span>{item.label}
                  </span>
                  {#if data}
                    <span
                      class="font-medium tabular-nums"
                      title={data.status.traffic === 'ready' ? undefined : monitoringStatusLabel(data.status.traffic)}
                    >
                      {data.status.traffic === 'ready' ? formatMonitoringRate(latest?.[item.key] ?? null) : '—'}
                    </span>
                  {:else}
                    <Skeleton class="h-6 w-16" aria-label={'Loading ' + item.label.toLowerCase() + ' rate'} />
                  {/if}
                </div>
              {/each}
            </div>
            {@render plot(traffic, data?.status.traffic ?? 'collecting', formatMonitoringRate, 190)}
          </Tabs.Content>
        </Card.Content>
      </Tabs.Root>
    </Card.Root>
  </div>
{/if}
