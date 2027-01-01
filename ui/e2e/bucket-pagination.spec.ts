import type { Page } from '@playwright/test'
import type { BucketDetail, BucketStorageRiskVersion, DeletedObjectItem } from '../src/api/client'
import { expect, mockReadyDashboard, signIn, test } from './fixtures'

const timestamp = '2026-10-10T00:00:00Z'
const bucket: BucketDetail = {
  id: 1,
  name: 'pagination-e2e',
  owner_access_key: 'SYSTEMTESTOWNER',
  default_copies: 2,
  minimum_durable_copies: 2,
  encrypted: false,
  max_object_size: 1_065_353_216,
  provider_selection_strategy: 'distribution',
  status: 'ready',
  object_count: 3,
  total_size_bytes: 3,
  created_at: timestamp,
  updated_at: timestamp,
  versioning_status: 'Enabled',
  versioning_enforced: true,
  data_sets: [],
  replacements: [],
  storage_health: {
    status: 'degraded',
    reason_codes: [],
    stale: false,
    abnormal_data_sets: 1,
    affected_versions_capped: 3,
    affected_versions_cap: 100,
    affected_versions_exceeds_cap: false,
  },
}

const views = [
  { name: 'Objects', search: '', path: 'objects', marker: 'after' },
  { name: 'Trash', search: '?tab=trash', path: 'objects/deleted', marker: 'after' },
  {
    name: 'Affected versions',
    search: '?tab=storage&risk=true',
    path: 'storage-health/affected-versions',
    marker: 'key_marker',
  },
] as const

function rowKey(id: number) {
  return `row-${String(id).padStart(3, '0')}`
}

function riskMarker(number: number) {
  return {
    key_marker: rowKey(number * 50),
    version_marker: `version-${number * 50}`,
    created_at_marker: `2026-10-09T23:59:5${number}.123456789Z`,
    stale_before: '2026-10-10T00:00:00.987654321Z',
  }
}

async function scrollToEnd(page: Page) {
  const offset = await page.evaluate(() => {
    window.scrollTo(0, document.body.scrollHeight)
    return window.scrollY
  })
  expect(offset).toBeGreaterThan(0)
  return offset
}

for (const view of views) {
  test(`${view.name} pagination preserves scroll history after cache eviction`, async ({ page, systemServer }) => {
    await page.clock.install()
    await mockReadyDashboard(page)
    let secondPage = Promise.withResolvers<void>()
    const marker = (id: number) => rowKey(id) + (view.name === 'Objects' ? '/file.txt' : '')
    const markers = [null, marker(50), marker(100)]
    const listing = `**/api/v1/buckets/pagination-e2e/${view.path}?*`
    await page.route('**/api/v1/buckets/pagination-e2e', (route) => route.fulfill({ json: bucket }))
    await page.route(listing, async (route) => {
      expect(route.request().method()).toBe('GET')
      const params = new URL(route.request().url()).searchParams
      const number = markers.indexOf(params.get(view.marker)) + 1
      expect(number).toBeGreaterThan(0)
      if (view.name === 'Affected versions' && number > 1) {
        expect(Object.fromEntries(params)).toMatchObject(riskMarker(number - 1))
      }
      if (number === 2) await secondPage.promise
      const ids = Array.from({ length: number === 3 ? 1 : 50 }, (_, i) => (number - 1) * 50 + i + 1)
      const paging = { has_more: number < 3, next_marker: markers[number] }
      if (view.name === 'Objects') {
        const folders = ids.map((id) => ({ name: rowKey(id), prefix: rowKey(id) + '/' }))
        await route.fulfill({ json: { ...paging, folders, objects: [] } })
      } else if (view.name === 'Trash') {
        const objects = ids.map(
          (id): DeletedObjectItem => ({
            key: rowKey(id),
            delete_marker_version_id: `deleted-${id}`,
            deleted_at: timestamp,
            restore_version_id: `version-${id}`,
            restore_size: 1,
            restore_content_type: 'text/plain',
            restore_etag: 'etag',
          })
        )
        await route.fulfill({ json: { ...paging, objects } })
      } else {
        const next = riskMarker(number)
        const versions = ids.map(
          (id): BucketStorageRiskVersion => ({
            key: rowKey(id),
            version_id: `version-${id}`,
            size: 1,
            state: 'stored',
            is_current: true,
            in_cache: true,
            content_type: 'text/plain',
            etag: 'etag',
            created_at: next.created_at_marker,
            updated_at: timestamp,
            readable_alternative_count: 0,
            has_readable_alternative: false,
            risk_data_sets: [],
          })
        )
        await route.fulfill({
          json: {
            versions,
            has_more: number < 3,
            next_key_marker: number < 3 ? next.key_marker : undefined,
            next_version_marker: number < 3 ? next.version_marker : undefined,
            next_created_at_marker: number < 3 ? next.created_at_marker : undefined,
            stale_before: next.stale_before,
          },
        })
      }
    })
    await signIn(page, systemServer.adminURL)
    const url = new URL(`/buckets/pagination-e2e${view.search}`, systemServer.adminURL)
    await page.goto(url.toString())
    const next = page.getByRole('button', { name: 'Next', exact: true })
    const previous = page.getByRole('button', { name: 'Previous', exact: true })
    const offset = () => page.evaluate(() => window.scrollY)
    const row = (id: number) =>
      view.name === 'Objects'
        ? page.getByRole('button', { name: rowKey(id), exact: true })
        : page.getByRole('note', { name: `Object key: ${rowKey(id)}`, exact: true })
    await expect(row(1)).toBeVisible()
    await next.press('Enter')
    const loading = page.getByRole('status', { name: 'Loading', exact: true })
    await expect(loading).toBeVisible()
    secondPage.resolve()
    await expect(row(51)).toBeInViewport()
    const target = view.name === 'Affected versions' ? 'heading' : 'region'
    await expect(page.getByRole(target, { name: view.name, exact: true })).toBeFocused()
    const secondURL = page.url()
    const bottom = await scrollToEnd(page)
    await next.click()
    await expect(row(101)).toBeInViewport()
    await previous.click()
    await expect(page).toHaveURL(secondURL)
    await expect(row(51)).toBeInViewport()
    await scrollToEnd(page)
    await next.click()
    await expect(row(101)).toBeInViewport()
    await page.goBack()
    await expect(row(100)).toBeInViewport()
    await expect.poll(offset).toBe(bottom)
    await page.evaluate(() => window.scrollTo(0, 340))
    await page.goBack()
    await expect(row(101)).toBeVisible()
    await page.clock.fastForward(310_000)
    secondPage = Promise.withResolvers<void>()
    await page.goBack()
    await expect(loading).toBeVisible()
    await expect
      .poll(() => page.evaluate(() => document.documentElement.scrollHeight - innerHeight))
      .toBeLessThan(bottom)
    secondPage.resolve()
    await expect(row(100)).toBeInViewport()
    await expect.poll(offset).toBe(bottom)
    await previous.focus()
    const refresh = page.waitForResponse(listing)
    await page.clock.fastForward(30_000)
    await refresh
    await expect(previous).toBeFocused()
    await expect.poll(offset).toBe(bottom)
    await page.goForward()
    await expect(row(101)).toBeVisible()
    await page.goForward()
    await expect(page).toHaveURL(secondURL)
    await expect.poll(offset).toBe(340)
    await previous.click()
    await expect(row(1)).toBeInViewport()
  })
}

test('object paging starts at the first row and preserves directory scroll positions in history', async ({
  page,
  systemServer,
}) => {
  await mockReadyDashboard(page)
  await page.route('**/api/v1/buckets/pagination-e2e', (route) => route.fulfill({ json: bucket }))
  await page.route('**/api/v1/buckets/pagination-e2e/objects?*', (route) => {
    const params = new URL(route.request().url()).searchParams
    const prefix = params.get('prefix') ?? ''
    const second = params.has('after')
    const folders = Array.from({ length: 50 }, (_, index) => {
      const name = `${second ? 'second' : 'first'}-${index}/`
      return { name, prefix: prefix + name }
    })
    return route.fulfill({
      json: { folders, objects: [], has_more: !second, next_marker: second ? undefined : 'after' },
    })
  })
  await signIn(page, systemServer.adminURL)
  const root = new URL('/buckets/pagination-e2e', systemServer.adminURL)
  await page.goto(root.href)
  const folder = (name: string) => page.getByRole('button', { name, exact: true })
  await folder('first-49/').click()
  await expect(page).toHaveURL(/prefix=first-49/i)
  await expect(folder('first-0/')).toBeInViewport()
  await scrollToEnd(page)
  await folder('Next').click()
  await expect(folder('second-0/')).toBeInViewport()
  await scrollToEnd(page)
  await folder('Previous').click()
  await expect(folder('first-0/')).toBeInViewport()
  const previous = await scrollToEnd(page)
  await folder('Next').click()
  await expect(folder('second-0/')).toBeInViewport()
  await page.evaluate(() => window.scrollTo(0, 340))
  await page.goBack()
  await expect(page).toHaveURL(/prefix=first-49[^&]*$/i)
  await expect(folder('first-49/').last()).toBeInViewport()
  await expect.poll(() => page.evaluate(() => window.scrollY)).toBe(previous)
  await page.goForward()
  await expect(page).toHaveURL(/prefix=first-49.*marker=after/i)
  await expect.poll(() => page.evaluate(() => window.scrollY)).toBe(340)
})

test('legacy trash and quoted dataset links keep the intended bucket filters', async ({ page, systemServer }) => {
  await page.route('**/api/v1/buckets/pagination-e2e', (route) => route.fulfill({ json: bucket }))
  await page.route('**/api/v1/buckets/pagination-e2e/objects/deleted?*', (route) =>
    route.fulfill({ json: { objects: [], has_more: false } })
  )
  await page.route('**/api/v1/buckets/pagination-e2e/storage-health/affected-versions?*', (route) =>
    route.fulfill({ json: { versions: [], has_more: false } })
  )
  await signIn(page, systemServer.adminURL)
  const url = new URL('/buckets/pagination-e2e?view=deleted', systemServer.adminURL)
  await page.goto(url.href)
  await expect(page.getByRole('tab', { name: 'Trash' })).toHaveAttribute('aria-selected', 'true')
  url.search = '?tab=storage&risk=true&risk_dataset=%2242%22&risk_key=a%2F%2Ffile.txt'
  const listing = page.waitForRequest('**/storage-health/affected-versions?*')
  await page.goto(url.href)
  const filters = new URL((await listing).url()).searchParams
  expect(filters.get('local_data_set_id')).toBe('42')
  expect(filters.get('key')).toBe('a//file.txt')
  await expect(page.getByRole('tab', { name: 'Storage' })).toHaveAttribute('aria-selected', 'true')
  await expect(page.getByLabel('Exact key')).toHaveValue('a//file.txt')
})
