import type { Page, Route } from '@playwright/test'
import type {
  ObservabilityDataSetObservation,
  ObservabilityListResponse,
  ObservabilityProviderObservation,
} from '../src/api/client'
import { savedProfile } from '../test/fixtures'
import { expect, signIn, test } from './fixtures'

function provider(id: string): ObservabilityProviderObservation {
  return {
    facts: { provider_id: id },
    upload_speed_testable: true,
    signal: {
      status: 'available',
      level: 'ok',
      reason_codes: [],
      freshness: { stale: false, warnings: [], last_checked_at: new Date().toISOString() },
    },
  }
}

async function openProviders(page: Page, adminURL: string, items: ObservabilityProviderObservation[]) {
  await page.route('**/api/v1/observability/providers?*', (route) =>
    route.fulfill({ json: { items, total: items.length, offset: 0 } })
  )
  await signIn(page, new URL('/storage-topology?tab=providers', adminURL).href, 'Storage')
}

test('speed tests follow each provider across tabs and report a delayed conflict', async ({ page, systemServer }) => {
  const first = provider('101')
  const second = provider('102')
  const pending = Promise.withResolvers<Route>()
  let starts = 0
  await page.route('**/api/v1/observability/providers/101/upload-speed-test', (route) => {
    starts++
    pending.resolve(route)
  })
  await page.route('**/api/v1/observability/providers/102/upload-speed-test', (route) => {
    second.upload_speed_test = { state: 'succeeded', bytes_per_second: 4 << 20, sample_bytes: 32 << 20 }
    return route.fulfill({ status: 202, json: { task_id: 902, state: 'testing' } })
  })
  await openProviders(page, systemServer.adminURL, [first, second])
  const row = page.getByRole('row').filter({ hasText: 'Registry 101' })
  const start = row.getByRole('button', { name: /upload speed/ })
  await start.click()
  const request = await pending.promise
  await expect(start).toBeDisabled()
  await page.getByRole('tab', { name: 'Data sets' }).click()
  await expect(row).toHaveCount(0)
  await page.getByRole('tab', { name: 'Providers' }).click()
  await expect(start).toBeDisabled()
  await row.getByRole('button', { name: 'Details for Registry 101' }).click()
  const sheet = page.getByRole('dialog', { name: 'Registry 101' })
  await expect(sheet.getByRole('button', { name: /upload speed/ })).toBeDisabled()
  await page.keyboard.press('Escape')
  await expect(sheet).toBeHidden()
  await page.getByRole('button', { name: 'Test upload speed for Registry 102' }).click()
  await expect(page.getByText('4.0 MiB/s', { exact: true })).toBeVisible()
  await expect(start).toBeDisabled()
  await request.fulfill({ status: 409, json: {} })
  await expect(page.getByText('Upload speed test not started')).toBeVisible()
  await expect(page.getByText(/Registry 101 is not available for testing/)).toBeVisible()
  await expect(start).toBeEnabled()
  expect(starts).toBe(1)
})

for (const view of ['Providers', 'Provider details', 'Data sets']) {
  test(`a speed test accepted on ${view} stays locked through the provider refresh`, async ({ page, systemServer }) => {
    await page.route('**/api/v1/events', (route) => route.fulfill({ status: 204 }))
    const item = provider('101')
    await openProviders(page, systemServer.adminURL, [item])
    const row = page.getByRole('row').filter({ hasText: 'Registry 101' })
    const sheet = page.getByRole('dialog', { name: 'Registry 101' })
    if (view === 'Provider details') await row.getByRole('button', { name: 'Details for Registry 101' }).click()
    const container = view === 'Provider details' ? sheet : row
    const action = container.getByRole('button', { name: /upload speed/ })
    await expect(action).toBeEnabled()
    let list = Promise.withResolvers<Route>()
    const pending = Promise.withResolvers<Route>()
    await page.route(/\/observability\/providers\?.*limit=20\b/, (route) => list.resolve(route))
    let starts = 0
    await page.route('**/api/v1/observability/providers/101/upload-speed-test', (route) => {
      starts++
      pending.resolve(route)
    })
    await action.click()
    const request = await pending.promise
    if (view === 'Data sets') {
      await page.getByRole('tab', { name: 'Data sets' }).click()
      await expect(row).toHaveCount(0)
    }
    item.upload_speed_testable = false
    item.upload_speed_test = { state: 'testing', bytes_per_second: 8 << 20, sample_bytes: 32 << 20 }
    const snapshot = page.waitForResponse(/\/observability\/providers\?.*limit=500\b/)
    await request.fulfill({ status: 202, json: { task_id: 901, state: 'testing' } })
    await (await snapshot).finished()
    if (view !== 'Data sets') {
      await list.promise
      await expect(action).toBeDisabled()
      await action.click({ force: true })
    }
    if (view === 'Providers') {
      list = Promise.withResolvers<Route>()
      await page.getByRole('tab', { name: 'Data sets' }).click()
      await expect(row).toHaveCount(0)
    }
    if (view !== 'Provider details') await page.getByRole('tab', { name: 'Providers' }).click()
    const read = await list.promise
    await expect(container.getByRole('button', { name: /upload speed/, disabled: false })).toHaveCount(0)
    await read.fulfill({ json: { items: [item], total: 1, offset: 0 } })
    await expect(container.getByText('Testing · last 8.0 MiB/s', { exact: true })).toBeVisible()
    await expect(action).toBeDisabled()
    expect(starts).toBe(1)
  })
}

test('a new filter cannot restore pre-test eligibility from an older first read', async ({ page, systemServer }) => {
  const item = provider('101')
  await page.route('**/api/v1/events', (route) => route.fulfill({ status: 204 }))
  const pending = Promise.withResolvers<Route>()
  const filtered = Promise.withResolvers<Route>()
  let starts = 0
  await page.route('**/api/v1/observability/providers/101/upload-speed-test', (route) => {
    starts++
    pending.resolve(route)
  })
  await openProviders(page, systemServer.adminURL, [item])
  await page.route(/\/observability\/providers\?.*status=available\b/, (route) => filtered.resolve(route), { times: 1 })
  const row = page.getByRole('row').filter({ hasText: 'Registry 101' })
  const action = row.getByRole('button', { name: /upload speed/ })
  await action.click()
  const request = await pending.promise
  await page.getByRole('tab', { name: 'Data sets' }).click()
  await page.getByRole('combobox', { name: 'Status' }).click()
  await page.getByRole('option', { name: 'Available', exact: true }).click()
  await page.getByRole('tab', { name: 'Providers' }).click()
  const stale = await filtered.promise
  item.upload_speed_testable = false
  item.upload_speed_test = { state: 'testing', sample_bytes: 32 << 20 }
  const snapshot = page.waitForResponse(/\/observability\/providers\?.*limit=500\b/)
  await request.fulfill({ status: 202, json: { task_id: 901, state: 'testing' } })
  await (await snapshot).finished()
  await stale.fulfill({ json: { items: [provider('101')], total: 1, offset: 0 } })
  await expect(page.getByRole('button', { name: 'Refresh', exact: true })).toHaveAttribute('aria-busy', 'false')
  await expect(action).toBeDisabled()
  await action.click({ force: true })
  await expect(row.getByText('Testing…', { exact: true })).toBeVisible()
  expect(starts).toBe(1)
})

test('speed conflicts stay inline until the provider sheet closes, then follow the original provider', async ({
  page,
  systemServer,
}) => {
  const pending = Promise.withResolvers<Route>()
  let starts = 0
  await page.route('**/api/v1/observability/providers/101/upload-speed-test', (route) => {
    if (++starts === 1) return route.fulfill({ status: 409, json: {} })
    pending.resolve(route)
  })
  await openProviders(page, systemServer.adminURL, [provider('101'), provider('102')])
  await page.getByRole('button', { name: 'Details for Registry 101' }).click()
  const sheet = page.getByRole('dialog', { name: 'Registry 101' })
  const action = sheet.getByRole('button', { name: /upload speed/ })
  const message = /Registry 101 is not available for testing/
  const toast = page.getByText('Upload speed test not started')
  await action.click()
  await expect(sheet.getByRole('alert')).toContainText(message)
  await expect(toast).toHaveCount(0)
  await action.click()
  const request = await pending.promise
  await expect(sheet.getByRole('alert')).toHaveCount(0)
  await page.keyboard.press('Escape')
  await expect(sheet).toBeHidden()
  await page.getByRole('tab', { name: 'Data sets' }).click()
  await page.getByRole('tab', { name: 'Providers' }).click()
  await expect(page.getByRole('button', { name: 'Testing upload speed for Registry 101' })).toBeDisabled()
  await page.getByRole('button', { name: 'Details for Registry 102' }).click()
  const other = page.getByRole('dialog', { name: 'Registry 102' })
  await expect(other).toBeVisible()
  await request.fulfill({ status: 409, json: {} })
  await expect(toast).toBeVisible()
  await expect(page.getByText(message)).toBeVisible()
  await expect(other.getByRole('alert')).toHaveCount(0)
})

test('a delayed speed test conflict cannot reach a new session', async ({ page, systemServer }) => {
  const pending = Promise.withResolvers<Route>()
  await page.route('**/api/v1/observability/providers/101/upload-speed-test', (route) => pending.resolve(route))
  await openProviders(page, systemServer.adminURL, [provider('101')])
  await page.getByRole('button', { name: 'Details for Registry 101' }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Test upload speed' }).click()
  const request = await pending.promise
  await page.keyboard.press('Escape')
  await page.getByRole('button', { name: 'Sign out' }).click()
  await page.getByLabel('Password').fill('system-test-admin-password')
  await page.getByRole('button', { name: 'Sign in' }).click()
  const action = page.getByRole('button', { name: 'Test upload speed for Registry 101' })
  await expect(action).toBeEnabled()
  const response = page.waitForResponse(request.request().url())
  await request.fulfill({ status: 409, json: {} })
  await (await response).finished()
  await page.getByRole('button', { name: 'Details for Registry 101' }).click()
  await expect(page.getByRole('dialog', { name: 'Registry 101' })).toBeVisible()
  await expect(page.getByText(/Upload speed test not started|Registry 101 is not available for testing/)).toHaveCount(0)
})

test('provider health distinguishes a failed check, stale results and missing observations', async ({
  page,
  systemServer,
}) => {
  const failed = provider('101')
  failed.signal.last_error = 'Provider request timed out'
  const stale = provider('102')
  stale.signal.freshness = {
    stale: true,
    warnings: ['stale_state'],
    last_checked_at: new Date(Date.now() - 3_600_000).toISOString(),
  }
  const missing = provider('103')
  missing.signal.status = 'unknown'
  missing.signal.freshness = { stale: false, warnings: ['no_state_recorded'] }
  await openProviders(page, systemServer.adminURL, [failed, stale, missing])
  for (const [id, badge, message] of [
    ['101', 'Available', 'Latest health check failed'],
    ['102', 'Available', 'Health information is out of date'],
    ['103', 'Unknown', 'Not checked yet'],
  ] as const) {
    const row = page.getByRole('row').filter({ hasText: `Registry ${id}` })
    await row.locator('[data-slot="badge"]').filter({ hasText: badge }).hover()
    await expect(page.getByRole('tooltip', { name: message, exact: true })).toBeVisible()
    await row.getByRole('button', { name: `Details for Registry ${id}` }).click()
    const sheet = page.getByRole('dialog', { name: `Registry ${id}` })
    const health = sheet.getByRole('alert')
    await expect(health).toContainText(message)
    if (id !== '102') await expect(sheet).not.toContainText('out of date')
    if (id === '101') {
      await expect(health).toContainText('Last successful check')
      await expect(health.getByRole('note', { name: `Last error: ${failed.signal.last_error}` })).toBeVisible()
      await page.context().grantPermissions(['clipboard-read', 'clipboard-write'])
      await health.getByRole('button', { name: 'Copy Last error' }).click()
      await expect.poll(() => page.evaluate(() => navigator.clipboard.readText())).toBe(failed.signal.last_error)
    } else {
      await expect(sheet).not.toContainText('check failed')
    }
    await page.keyboard.press('Escape')
    await expect(sheet).toBeHidden()
  }
})

function availableSnapshot<T>(item: T): ObservabilityListResponse<T> {
  return {
    items: [item],
    summary: { total: 1, available: 1, degraded: 0, unavailable: 0, unknown: 0 },
    summary_signal: { level: 'ok', freshness: { stale: false, warnings: [] } },
    total: 1,
    offset: 0,
    limit: 500,
  }
}

async function mockRetiredReplica(page: Page) {
  const replica: ObservabilityDataSetObservation = {
    facts: {
      bucket_id: 16,
      bucket_name: 'media-15',
      local_data_set_id: 0,
      copy_index: 0,
      chain_data_set_id: '5015',
      provider_id: '101',
      local_status: 'retired',
      active_piece_count: 4,
    },
    signal: { status: 'available', level: 'ok', reason_codes: [], freshness: { stale: false, warnings: [] } },
  }
  await page.route('**/api/v1/observability/data-sets?*', (route) =>
    route.fulfill({ json: availableSnapshot(replica) })
  )
  return replica
}

test('leaving an inventory tab cancels only its page read and keeps the shared snapshot', async ({
  page,
  systemServer,
}) => {
  await page.clock.install()
  const releaseSnapshot = Promise.withResolvers<void>()
  let snapshotReads = 0
  const pages: string[] = []
  const aborted: string[] = []
  await page.route('**/api/v1/events', (route) => route.fulfill({ status: 204 }))
  const replica = await mockRetiredReplica(page)
  const item = provider(replica.facts.provider_id)
  item.provider_profile = savedProfile(item.facts.provider_id, 'System provider 101')
  await page.route(/\/observability\/providers\?.*limit=500\b/, async (route) => {
    snapshotReads++
    await releaseSnapshot.promise
    await route.fulfill({ json: availableSnapshot(item) })
  })
  await page.route(/\/observability\/(providers|data-sets)\?.*limit=20\b/, (route) => {
    pages.push(new URL(route.request().url()).pathname)
  })
  page.on('requestfailed', (request) => {
    if (request.url().includes('/observability/')) aborted.push(new URL(request.url()).pathname)
  })
  await signIn(page, new URL('/storage-topology?tab=providers', systemServer.adminURL).href, 'Storage')
  const providers = '/api/v1/observability/providers'
  const dataSets = '/api/v1/observability/data-sets'
  await expect.poll(() => snapshotReads).toBe(1)
  await expect.poll(() => pages).toEqual([providers])
  await page.getByRole('tab', { name: 'Data sets' }).click()
  await expect.poll(() => pages).toEqual([providers, dataSets])
  await expect.poll(() => aborted).toEqual([providers])
  releaseSnapshot.resolve()
  await page.getByRole('tab', { name: 'Topology' }).click()
  await expect.poll(() => aborted).toEqual([providers, dataSets])
  await page.getByRole('switch', { name: 'Show retired' }).click()
  await expect(page.getByText('System provider 101', { exact: true })).toBeVisible()
  await page.clock.fastForward(2_000)
  expect(pages).toEqual([providers, dataSets])
  expect(aborted).toEqual([providers, dataSets])
  expect(snapshotReads).toBe(1)
})

test('topology controls follow the chosen theme when the system theme is opposite', async ({ page, systemServer }) => {
  await mockRetiredReplica(page)
  await signIn(page, new URL('/storage-topology?show_retired=true', systemServer.adminURL).href, 'Storage')
  const controls = page.getByRole('button', { name: /zoom in|zoom out|fit view/i })
  await expect(controls).toHaveCount(3)
  for (const theme of ['Light', 'Dark']) {
    await page.emulateMedia({ colorScheme: theme === 'Light' ? 'dark' : 'light' })
    await page.getByRole('button', { name: /^Theme:/ }).click()
    await page.getByRole('menuitemradio', { name: theme }).click()
    await expect(page.getByRole('button', { name: `Theme: ${theme}` })).toBeVisible()
    const colors = await page.evaluate(() => {
      const style = getComputedStyle(document.body)
      const sample = document.createElement('span')
      sample.style.color = 'var(--muted)'
      document.body.append(sample)
      const hover = getComputedStyle(sample).color
      sample.remove()
      return { background: style.backgroundColor, icon: style.color, hover }
    })
    await controls.first().focus()
    await page.keyboard.press('Shift+Tab')
    for (const button of await controls.all()) {
      await expect(button).toHaveCSS('background-color', colors.background)
      await expect(button.locator('svg')).toHaveCSS('fill', colors.icon)
      await page.keyboard.press('Tab')
      await expect(button).toBeFocused()
      await expect(button).toHaveCSS('background-color', colors.background)
      await expect(button.locator('svg')).toHaveCSS('fill', colors.icon)
      await button.hover()
      await expect(button).toHaveCSS('background-color', colors.hover)
      await expect(button.locator('svg')).toHaveCSS('fill', colors.icon)
    }
  }
})

test('a topology link locates a retired replica and refresh preserves the chosen zoom', async ({
  page,
  systemServer,
}) => {
  const target = await mockRetiredReplica(page)
  await signIn(page, systemServer.adminURL)
  await page.goto(
    new URL('/storage-topology?bucket=media-15&provider=%22101%22&local_data_set_id=0', systemServer.adminURL).href
  )
  const sheet = page.getByRole('dialog', { name: 'Data set #5015' })
  await expect(sheet).toBeVisible()
  await expect(sheet.getByRole('link', { name: 'media-15', exact: true })).toBeVisible()
  await expect(page).toHaveURL(/show_retired=true/)
  const node = page.getByRole('main', { includeHidden: true }).getByText('Data set #5015', { exact: true })
  await expect(node).toBeInViewport({ ratio: 0.9 })
  await page.keyboard.press('Escape')
  await expect(sheet).toBeHidden()
  await expect(page).not.toHaveURL(/local_data_set_id=/)
  await expect(node).toBeInViewport({ ratio: 0.9 })
  const initial = await node.boundingBox()
  if (!initial) throw new Error('Linked data set is not visible')
  await page.getByRole('button', { name: /zoom out/i }).click()
  await expect.poll(async () => (await node.boundingBox())?.width).toBeLessThan(initial.width * 0.95)
  target.facts.active_piece_count = 0
  await page.getByRole('button', { name: 'Refresh', exact: true }).click()
  await expect(page.getByText('Pieces: None', { exact: true })).toBeInViewport()
  await expect(node).toBeInViewport({ ratio: 0.9 })
  expect((await node.boundingBox())?.width).toBeLessThan(initial.width * 0.95)
  await node.click()
  await expect(sheet).toBeVisible()
})

test('re-entering a topology filter through history does not reopen a stale selection', async ({
  page,
  systemServer,
}) => {
  await mockRetiredReplica(page)
  await signIn(page, new URL('/storage-topology', systemServer.adminURL).href, 'Storage')
  const showRetired = page.getByRole('switch', { name: 'Show retired' })
  await expect(showRetired).not.toBeChecked()
  await showRetired.click()
  await expect(page).toHaveURL(/show_retired=true/)
  const node = page.getByText('Data set #5015', { exact: true })
  await node.click()
  const details = page.getByRole('dialog', { name: 'Data set #5015' })
  await expect(details).toBeVisible()
  await page.goBack()
  await expect(details).toBeHidden()
  await expect(showRetired).not.toBeChecked()
  await expect(node).toHaveCount(0)
  await page.goForward()
  await expect(showRetired).toBeChecked()
  await expect(node).toBeInViewport()
  await expect(details).toHaveCount(0)
})
