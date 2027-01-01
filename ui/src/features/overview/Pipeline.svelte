<script lang="ts">
  import { BarChart, type ChartState, Tooltip, truncateText } from 'layerchart'
  import type { PipelineDisplayRow } from '@/lib/overview'
  import { formatNumber } from '@/lib/utils'
  import * as Chart from '$lib/components/ui/chart/index.js'
  import ChartReader from './ChartReader.svelte'

  let { rows }: { rows: PipelineDisplayRow[] } = $props()
  const config = { total: { label: 'Tasks', color: 'var(--chart-2)' } }
  let chart = $state<ChartState<PipelineDisplayRow>>()
  const hovering = $derived(rows.includes(chart?.tooltip.data))
  let width = $state(0)
  const peak = $derived(Math.max(...rows.map((row) => row.total)))
  const ticks = $derived(width < 360 ? [0, peak] : undefined)
</script>

<div class="relative" bind:clientWidth={width}>
  <ChartReader
    label="Active task pipeline"
    {rows}
    describe={(row) =>
      row.label + ' · Pending ' + formatNumber(row.pending) + ' · Running ' + formatNumber(row.running)}
  />
  <Chart.Container {config} class="h-60 w-full">
    <BarChart
      bind:context={chart}
      orientation="horizontal"
      padding="auto"
      data={rows}
      y="label"
      x="total"
      series={[{ key: 'total', color: 'var(--color-total)' }]}
      highlight={hovering && { area: true }}
      grid={{ xTicks: ticks }}
      props={{
        xAxis: { ticks, format: (n: number) => (Number.isInteger(n) ? String(n) : '') },
        yAxis: { format: (label: string) => truncateText(label, { maxWidth: width / 2 }) },
      }}
    >
      {#snippet tooltip()}
        {#if hovering}
          <Tooltip.Root
            variant="none"
            class="rounded-lg border bg-popover px-2.5 py-1.5 text-xs text-popover-foreground shadow-xl"
          >
            {#snippet children({ data })}
              <Tooltip.Header value={data.label} />
              <Tooltip.List>
                <Tooltip.Item label="Pending" value={formatNumber(data.pending)} />
                <Tooltip.Item label="Running" value={formatNumber(data.running)} />
              </Tooltip.List>
            {/snippet}
          </Tooltip.Root>
        {/if}
      {/snippet}
    </BarChart>
  </Chart.Container>
</div>
