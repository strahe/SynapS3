<script lang="ts" module>
  import type { MonitoringChartPoint, MonitoringSeriesKey } from '@/lib/monitoring'
  export type Series = {
    key: MonitoringSeriesKey
    label: string
    color: string
  }
</script>

<script lang="ts">
  import { type ChartState, Circle, LineChart } from 'layerchart'
  import { formatMonitoringTime, isolatedMonitoringPoints } from '@/lib/monitoring'
  import * as Chart from '$lib/components/ui/chart/index.js'
  import ChartReader from './ChartReader.svelte'

  let {
    rows,
    domain,
    series,
    format,
    showTime = true,
  }: {
    rows: MonitoringChartPoint[]
    domain: [number, number]
    series: Series[]
    format: (n: number | null) => string
    showTime?: boolean
  } = $props()
  const ticks = $derived(Array.from({ length: 5 }, (_, i) => domain[0] + ((domain[1] - domain[0]) * i) / 4))
  const config = $derived(
    Object.fromEntries(series.map((item) => [item.key, { label: item.label, color: item.color }]))
  )
  const samples = $derived(rows.filter((row) => series.some(({ key }) => row[key] != null)))
  let chart = $state<ChartState<MonitoringChartPoint>>()
  const hovering = $derived(samples.includes(chart?.tooltip.data) && chart?.tooltip.series[0]?.key === series[0]?.key)
  const names = $derived(series.map((item) => item.label).join(' and '))
  function describe(row: MonitoringChartPoint) {
    return [
      formatMonitoringTime(row.timestamp, true),
      ...series.map((item) => item.label + ' ' + format(row[item.key])),
    ].join(' · ')
  }
  const peak = $derived(Math.max(1, ...rows.map((row) => Math.max(...series.map(({ key }) => row[key] ?? 0)))))
</script>

<ChartReader label={names + ' samples'} rows={samples} {describe} />
<Chart.Container {config} class="h-full w-full">
  <LineChart
    bind:context={chart}
    data={rows}
    flatData={samples}
    x="timestamp"
    {series}
    padding={{ left: 'auto', right: 16, top: 8, bottom: showTime ? 'auto' : 6 }}
    xDomain={domain}
    yDomain={[0, peak]}
    axis={showTime ? true : 'y'}
    grid={{ y: true, yTicks: [0, peak / 2, peak] }}
    tooltipContext={samples.length > 0 && { mode: 'bisect-x' }}
    highlight={hovering && { points: true }}
    props={{
      xAxis: { ticks, format: (t: number) => formatMonitoringTime(t), tickOcclusion: true },
      yAxis: { ticks: [0, peak / 2, peak], format: (n: number) => (n !== 0 && !samples.length ? '' : format(n)) },
      spline: { strokeWidth: 1.75, 'stroke-linecap': 'round' },
    }}
  >
    {#snippet points({ context })}
      {#each series as item (item.key)}
        {#each isolatedMonitoringPoints(rows, item.key) as point (point.timestamp)}
          <Circle cx={context.xScale(point.timestamp)} cy={context.yScale(point.value)} r={3} fill={item.color} />
        {/each}
      {/each}
    {/snippet}
    {#snippet tooltip()}
      {#if hovering}
        <Chart.Tooltip labelFormatter={(t: unknown) => formatMonitoringTime(Number(t), true)}>
          {#snippet formatter({ name, value })}
            <span class="text-muted-foreground">{name}</span>
            <span class="ml-auto tabular-nums">{format(typeof value === 'number' ? value : null)}</span>
          {/snippet}
        </Chart.Tooltip>
      {/if}
    {/snippet}
  </LineChart>
</Chart.Container>
