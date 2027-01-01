import type { Page } from '@playwright/test'
import type { MonitoringData, OverviewData } from '../src/api/client'
import { expect, signIn, test } from './fixtures'

test('keyboard readings skip sample gaps and stale monitoring recovers after a delayed refresh', async ({
  page,
  systemServer,
}) => {
  await page.clock.install()
  const refresh = Promise.withResolvers<void>()
  let reads = 0
  await page.route('**/api/v1/monitoring', async (route) => {
    if (++reads === 2) await refresh.promise
    const response = await route.fetch()
    const data: MonitoringData = await response.json()
    const end = Date.parse(data.snapshot_at)
    const storageRate = reads === 1 ? 4096 : 12288
    data.sampled_at = data.snapshot_at
    data.status.traffic = 'ready'
    data.points = [1, 2].map((n) => ({
      at: new Date(end - (2 - n) * 60_000).toISOString(),
      cpu_cores: null,
      rss_bytes: null,
      client_upload_bytes_per_second: n * 1024,
      client_download_bytes_per_second: n * 2048,
      storage_upload_bytes_per_second: n * storageRate,
      storage_download_bytes_per_second: n * 2 * storageRate,
      gap_before: n === 2,
    }))
    await route.fulfill({ response, json: data })
  })
  await signIn(page, systemServer.adminURL)
  const traffic = page.getByRole('slider', { name: 'Upload and Download samples' })
  await expect(traffic).toHaveAttribute('aria-valuetext', /Upload 1 KiB\/s · Download 2 KiB\/s/)
  await traffic.press('ArrowRight')
  await expect(traffic).toHaveAttribute('aria-valuetext', /Upload 2 KiB\/s · Download 4 KiB\/s/)
  await expect(page.getByText(/Upload 2 KiB\/s · Download 4 KiB\/s/)).toBeVisible()
  const client = page.getByRole('tab', { name: 'Client', exact: true })
  const plot = page.getByRole('tabpanel').locator('.lc-tooltip-context')
  const tooltip = page.locator('.lc-tooltip-content')
  await client.focus()
  await plot.hover()
  await expect(tooltip).toContainText('1 KiB/s')
  await page.keyboard.press('ArrowRight')
  await expect(page.getByRole('tab', { name: 'Storage', exact: true })).toBeFocused()
  await expect(tooltip.getByText('1 KiB/s', { exact: true })).toHaveCount(0)
  await plot.hover({ position: { x: 10, y: 20 } })
  await expect(tooltip).toContainText('4 KiB/s')
  await traffic.press('Home')
  await expect(traffic).toHaveAttribute('aria-valuetext', /Upload 4 KiB\/s · Download 8 KiB\/s/)

  const warning = page.getByText('Monitoring is out of date')
  await page.clock.fastForward(16_000)
  await expect.poll(() => reads).toBe(2)
  await expect(warning).toHaveCount(0)
  await page.clock.fastForward(30_000)
  await expect(warning).toBeVisible()
  refresh.resolve()
  await expect(traffic).toHaveAttribute('aria-valuetext', /Upload 12 KiB\/s · Download 24 KiB\/s/)
  await expect(traffic).toBeFocused()
  await expect(tooltip.getByText('4 KiB/s', { exact: true })).toHaveCount(0)
  await expect(warning).toHaveCount(0)
  await expect(page.getByRole('tab', { name: 'Storage', exact: true })).toHaveAttribute('aria-selected', 'true')
})

test('isolated readings and zero values remain visible and gaps have no readings of their own', async ({
  page,
  systemServer,
}) => {
  await page.route('**/api/v1/monitoring', async (route) => {
    const response = await route.fetch()
    const data: MonitoringData = await response.json()
    data.status = { cpu: 'collecting', rss: 'ready', traffic: 'ready' }
    data.sampled_at = data.window_end
    data.points = [data.window_start, data.window_end].map((at, i) => ({
      at,
      cpu_cores: null,
      rss_bytes: i ? 4096 : null,
      client_upload_bytes_per_second: i ? 2048 : 0,
      client_download_bytes_per_second: null,
      storage_upload_bytes_per_second: null,
      storage_download_bytes_per_second: null,
      gap_before: i === 1,
    }))
    await route.fulfill({ response, json: data })
  })
  await signIn(page, systemServer.adminURL)
  const tooltip = page.locator('.lc-tooltip-content')
  const memory = page.getByRole('slider', { name: 'Memory samples' })
  const memoryPlot = memory.locator('..')
  await expect(memory).toHaveAttribute('aria-valuetext', /Memory 4 KiB/)
  await expect(memoryPlot.locator('circle')).toBeVisible()
  await memoryPlot.locator('.lc-tooltip-context').hover()
  await expect(tooltip).toContainText('4 KiB')
  const traffic = page.getByRole('tabpanel')
  const samples = traffic.getByRole('slider')
  await expect(samples).toHaveAttribute('aria-valuetext', /Upload 0 B\/s · Download —/)
  await expect(traffic.locator('circle')).toHaveCount(2)
  await traffic.locator('.lc-tooltip-context').hover({ position: { x: 10, y: 10 } })
  await expect(tooltip).toContainText('0 B/s')
  await traffic.locator('.lc-tooltip-context').hover()
  await expect(tooltip).toContainText(/0 B\/s|2 KiB\/s/)
})

const task = (operation: string, total: number) => ({
  operation,
  total,
  by_status: { pending: total - 1, running: 1 },
})

async function mockPipeline(page: Page, rows: () => OverviewData['tasks']['active_pipeline']) {
  await page.clock.install()
  await page.route('**/api/v1/overview', async (route) => {
    const response = await route.fetch()
    const data: OverviewData = await response.json()
    data.tasks.active_pipeline = rows()
    await route.fulfill({ response, json: data })
  })
}

test('a missing trend module leaves both monitoring panels usable with one reload action', async ({
  page,
  systemServer,
}) => {
  const trend = Promise.withResolvers<void>()
  await page.route('**/api/v1/monitoring', async (route) => {
    const response = await route.fetch()
    const data: MonitoringData = await response.json()
    data.status = { cpu: 'unavailable', rss: 'ready', traffic: 'collecting' }
    await route.fulfill({ response, json: data })
  })
  await page.route('**/assets/Trend-*.js', async (route) => {
    await trend.promise
    await route.fulfill({ status: 404 })
  })
  await signIn(page, systemServer.adminURL)
  const storage = page.getByRole('tab', { name: 'Storage', exact: true })
  await storage.click()
  await page.getByRole('button', { name: 'Traffic details' }).click()
  const details = page.getByText('Transfers with storage providers.')
  await expect(details).toBeVisible()
  trend.resolve()
  await expect(page.getByText('Could not load monitoring charts.')).toBeVisible()
  await expect(details).toBeVisible()
  await expect(storage).toHaveAttribute('aria-selected', 'true')
  const reload = page.getByRole('button', { name: 'Reload page' })
  await expect(reload).toHaveCount(1)
  await expect(page.getByRole('button', { name: 'Process details' })).toBeEnabled()
  await page.keyboard.press('Escape')
  await expect(page.getByRole('status').filter({ hasText: 'Unavailable' })).toBeVisible()
  await expect(page.getByRole('tabpanel').getByText('Waiting for sample', { exact: true })).toBeVisible()
  await page.unroute('**/assets/Trend-*.js')
  await reload.click()
  await expect(page.locator('[data-slot="chart"]')).toHaveCount(3)
  await expect(reload).toHaveCount(0)
})

test('a missing pipeline module keeps task counts until the user reloads', async ({ page, systemServer }) => {
  await mockPipeline(page, () => [task('storage_commit', 13)])
  await page.route('**/assets/Pipeline-*.js', (route) => route.fulfill({ status: 404 }))
  await signIn(page, systemServer.adminURL)
  await expect(page.getByText('Could not load the task chart.')).toBeVisible()
  await expect(page.getByText('Pending 12 · Running 1')).toBeVisible()
  await page.unroute('**/assets/Pipeline-*.js')
  await page.getByRole('button', { name: 'Reload page' }).click()
  await expect(page.getByRole('slider', { name: 'Active task pipeline' })).toBeVisible()
})

test('the pipeline updates hovered tasks without losing keyboard focus', async ({ page, systemServer }) => {
  const errors: string[] = []
  page.on('console', (msg) => {
    if (msg.type() === 'error' && msg.text().includes('<rect>')) errors.push(msg.text())
  })
  let rows = [task('storage_commit', 13), task('cache_reconcile_durability', 15)]
  await mockPipeline(page, () => rows)
  await signIn(page, systemServer.adminURL)
  const slider = page.getByRole('slider', { name: 'Active task pipeline' })
  const first = page.locator('.lc-tooltip-rect').first()
  const tooltip = page.locator('.lc-tooltip-content')
  await slider.press('Home')
  await first.hover()
  await expect(tooltip).toContainText('Commit batch')
  await expect(tooltip).toContainText('12')
  rows = [task('storage_commit', 21), task('cache_reconcile_durability', 15)]
  await page.clock.fastForward(11_000)
  await expect(slider).toHaveAttribute('aria-valuetext', /Pending 20/)
  await expect(slider).toBeFocused()
  await expect(tooltip.getByText('12')).toHaveCount(0)
  await first.hover({ position: { x: 5, y: 10 } })
  await expect(tooltip).toContainText('20')
  rows = [task('cache_reconcile_durability', 15)]
  await page.clock.fastForward(11_000)
  await expect(slider).toHaveAttribute('aria-valuetext', /Recheck cache release/)
  await expect(slider).toBeFocused()
  await expect(tooltip.getByText('Commit batch')).toHaveCount(0)
  expect(errors).toEqual([])
})

test('the narrow pipeline has integer ticks and an opaque themed tooltip', async ({ page, systemServer }) => {
  await page.setViewportSize({ width: 320, height: 800 })
  let rows = [task('cache_reconcile_durability', 15)]
  await mockPipeline(page, () => rows)
  await signIn(page, systemServer.adminURL)
  const pipeline = page.getByRole('slider', { name: 'Active task pipeline' }).locator('..')
  const ticks = pipeline.locator('.placement-bottom')
  await expect(ticks.getByText('0', { exact: true })).toBeVisible()
  await expect(ticks.getByText('15', { exact: true })).toBeVisible()
  rows = [task('approved_provider_refresh', 1), task('cache_reconcile_durability', 1)]
  await page.clock.fastForward(11_000)
  await expect(pipeline.locator('.lc-tooltip-rect')).toHaveCount(2)
  await expect(ticks.getByText('0', { exact: true })).toBeVisible()
  await expect(ticks.getByText('1', { exact: true })).toBeVisible()
  await page.evaluate(() => {
    const { style } = document.documentElement
    style.setProperty('--popover', 'rgb(249, 247, 230)')
    style.setProperty('--popover-foreground', 'rgb(19, 35, 44)')
  })
  await pipeline.locator('.lc-tooltip-rect').first().hover()
  const tooltip = page.locator('.lc-tooltip-content')
  await expect(tooltip).toContainText('Recheck cache release')
  await expect(tooltip.getByText('Pending')).toHaveCSS('color', 'rgb(19, 35, 44)')
  await expect(tooltip.getByText('1', { exact: true })).toHaveCSS('color', 'rgb(19, 35, 44)')
  await expect(page.locator('.lc-tooltip-container')).toHaveCSS('background-color', 'rgb(249, 247, 230)')
})
