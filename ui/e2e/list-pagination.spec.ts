import { Buffer } from 'node:buffer'
import type { Locator, Page } from '@playwright/test'
import type {
  BucketStorageRiskVersion,
  CommitBatch,
  ObjectVersionItem,
  TaskItem,
  UploadSpeedSummary,
} from '../src/api/client'
import { createOwnedBucket, expect, signIn, test } from './fixtures'
import { defaultPolicy, mockTaskDetails, mockTaskList } from './task-fixtures'

const timestamp = '2026-10-10T00:00:00Z'
const bucket = 'paged-list-e2e'
const file = {
  key: 'report.txt',
  size: 1,
  state: 'stored',
  content_type: 'text/plain',
  etag: 'etag',
  created_at: timestamp,
  updated_at: timestamp,
} as const

function button(container: Page | Locator, name: string) {
  return container.getByRole('button', { name, exact: true })
}

async function createReadyBucket(page: Page, adminURL: string) {
  await createOwnedBucket(page, adminURL, bucket)
  await expect(button(page, 'Upload files').first()).toBeEnabled({ timeout: 20_000 })
}

test.beforeEach(async ({ page }) => {
  await page.route('**/api/v1/filecoin/readiness', (route) =>
    route.fulfill({
      json: {
        status: 'unknown',
        mode: 'runtime',
        checked_at: timestamp,
        checks: [
          { id: 'payment_runway', status: 'unknown', message: 'Payment account runway could not be calculated.' },
        ],
      },
    })
  )
})

test('deep object prefixes leave the new page visible on short screens', async ({ page, systemServer }) => {
  const prefix = 'projects/acme/backups/2026/12/31/eu-west-1/archive/chunks/'
  await createReadyBucket(page, systemServer.adminURL)
  await page.route(`**/api/v1/buckets/${bucket}/objects?*`, (route) => {
    const params = new URL(route.request().url()).searchParams
    const second = params.has('after')
    const folders = Array.from({ length: 50 }, (_, i) => {
      const name = 'segment-' + String((second ? 50 : 0) + i).padStart(3, '0')
      return { name, prefix: prefix + name + '/' }
    })
    const next_marker = second ? undefined : prefix + 'segment-049/part.bin'
    return route.fulfill({ json: { folders, objects: [], has_more: !second, next_marker } })
  })
  const url = new URL(`/buckets/${bucket}`, systemServer.adminURL)
  url.searchParams.set('prefix', prefix)
  await page.setViewportSize({ width: 320, height: 568 })
  await page.goto(url.href)
  await button(page, 'Next').click()
  await expect(button(page, 'segment-050')).toBeInViewport({ ratio: 1 })
  await button(page, 'Previous').press('Enter')
  await expect(button(page, 'segment-000')).toBeInViewport({ ratio: 1 })
  expect(new URL(page.url()).searchParams.get('prefix')).toBe(prefix)
})

test('provider paging starts below the readiness and partial topology notices', async ({ page, systemServer }) => {
  const total = 501
  const freshness = { stale: false, warnings: [], last_checked_at: timestamp }
  const signal = { status: 'available', level: 'ok', reason_codes: [], freshness }
  const providers = Array.from({ length: total }, (_, i) => ({ facts: { provider_id: String(i + 101) }, signal }))
  await page.route('**/api/v1/observability/providers?*', (route) => {
    const params = new URL(route.request().url()).searchParams
    const offset = Number(params.get('offset'))
    const limit = Number(params.get('limit'))
    return route.fulfill({
      json: {
        items: providers.slice(offset, offset + limit),
        total,
        offset,
        limit,
        summary: { total, available: total, degraded: 0, unavailable: 0, unknown: 0 },
        summary_signal: { level: 'ok', freshness },
      },
    })
  })
  await page.setViewportSize({ width: 320, height: 568 })
  await signIn(page, new URL('/storage-topology?tab=providers', systemServer.adminURL).href, 'Storage')
  await expect(page.getByText('Topology is incomplete')).toBeVisible()
  await button(page, 'Next').click()
  await expect(page.getByRole('note', { name: 'Registry ID: 121' })).toBeInViewport({ ratio: 1 })
  await button(page, 'Previous').press('Enter')
  await expect(page.getByRole('note', { name: 'Registry ID: 101' })).toBeInViewport({ ratio: 1 })
  await expect(page.getByRole('region', { name: 'Providers' })).toBeFocused()
})

test('affected versions start each page at the first row and preserve filter and scroll history', async ({
  page,
  systemServer,
}) => {
  await createReadyBucket(page, systemServer.adminURL)
  await page.route(`**/api/v1/buckets/${bucket}/storage-health/affected-versions?*`, (route) => {
    const params = new URL(route.request().url()).searchParams
    expect(params.get('prefix')).toBe('reports/')
    const offset = params.has('key_marker') ? 50 : 0
    const versions = Array.from(
      { length: 50 },
      (_, i): BucketStorageRiskVersion => ({
        ...file,
        key: `reports/${offset + i}.txt`,
        version_id: `v${offset + i}`,
        is_current: true,
        in_cache: true,
        readable_alternative_count: 0,
        has_readable_alternative: false,
        risk_data_sets: [],
      })
    )
    const last = offset ? undefined : versions.at(-1)
    return route.fulfill({
      json: {
        versions,
        has_more: Boolean(last),
        next_key_marker: last?.key,
        next_version_marker: last?.version_id,
        next_created_at_marker: last?.created_at,
        stale_before: timestamp,
      },
    })
  })
  await page.setViewportSize({ width: 320, height: 740 })
  await page.goto(
    new URL(`/buckets/${bucket}?tab=storage&risk=true&risk_prefix=reports%2F`, systemServer.adminURL).href
  )
  const row = (index: number) => page.getByRole('note', { name: `Object key: reports/${index}.txt` })
  await expect(row(0)).toBeVisible()
  await button(page, 'Next').click()
  await expect(row(50)).toBeInViewport({ ratio: 1 })
  await button(page, 'Previous').press('Enter')
  await expect(row(0)).toBeInViewport({ ratio: 1 })
  await expect(page.getByRole('heading', { name: 'Affected versions' })).toBeFocused()
  await page.evaluate(() => window.scrollTo(0, document.body.scrollHeight))
  const previous = await page.evaluate(() => window.scrollY)
  expect(previous).toBeGreaterThan(0)
  await button(page, 'Next').click()
  await expect(row(50)).toBeInViewport()
  await page.evaluate(() => window.scrollTo(0, 340))
  await page.goBack()
  await expect(page.getByLabel('Key prefix')).toHaveValue('reports/')
  await expect(row(49)).toBeInViewport()
  await expect.poll(() => page.evaluate(() => window.scrollY)).toBe(previous)
  await page.goForward()
  await expect(row(50)).toBeVisible()
  await expect.poll(() => page.evaluate(() => window.scrollY)).toBe(340)
})

async function checkPagingWithNotices(page: Page, url: URL, title: string, first: Locator, second: Locator) {
  const summary: UploadSpeedSummary = {
    auto_scope: 'trusted',
    trusted: { total: 2, succeeded: 2, failed: 0, testing: 0, untested: 0 },
    other: { total: 2, succeeded: 0, failed: 0, testing: 0, untested: 2 },
    selectable_providers: 2,
    required_copies: 2,
    ready: true,
    can_provision_default: true,
    can_test_remaining: true,
  }
  await page.route('**/api/v1/observability/providers/upload-speed-summary', (route) =>
    route.fulfill({ json: summary })
  )
  await page.setViewportSize({ width: 320, height: 568 })
  await signIn(page, url.href, title)
  await expect(page.getByText('Payment account runway could not be calculated.')).toBeVisible()
  await expect(page.getByText('More providers available')).toBeVisible()
  await button(page, 'Next').click()
  await expect(second).toBeInViewport({ ratio: 1 })
  await button(page, 'Previous').press('Enter')
  await expect(first).toBeInViewport({ ratio: 1 })
  const heading = page.getByRole('heading', { name: title, exact: true })
  await expect(heading).toBeFocused()
  await expect(heading).toBeInViewport({ ratio: 1 })
  await button(page, 'Next').click()
  await expect(second).toBeInViewport({ ratio: 1 })
}

test('batch paging keeps the first ID visible below both notices and the submission alert', async ({
  page,
  systemServer,
}) => {
  await page.route('**/api/v1/commit-batches?*', (route) => {
    const second = new URL(route.request().url()).searchParams.has('cursor')
    const batches = Array.from(
      { length: 20 },
      (_, i): CommitBatch => ({
        request_id: `batch-${(second ? 120 : 140) - i}`,
        status: 'collecting',
        bucket_name: bucket,
        provider_id: '101',
        provider_name: null,
        data_set_id: String(i + 1),
        data_set_row_id: i + 1,
        member_count: 1,
        max_pieces: 32,
        total_bytes: 1,
        oldest_ready_at: timestamp,
        collection_deadline: '2026-10-10T00:00:01Z',
        seal_requested_at: null,
        sealed_at: null,
        submitted_at: null,
        confirmed_at: null,
        created_at: timestamp,
        can_seal: true,
        task_id: (second ? 120 : 140) - i,
        task_status: 'pending',
        status_message: null,
        last_error: null,
        tx_hash: null,
        confirmed_tx_hash: null,
      })
    )
    const last = second ? undefined : batches.at(-1)
    const next_cursor =
      last &&
      Buffer.from(JSON.stringify({ created_at: last.created_at, request_id: last.request_id })).toString('base64url')
    return route.fulfill({ json: { batches, next_cursor } })
  })
  const id = (number: number) => page.getByRole('note', { name: `Batch ID: batch-${number}`, exact: true })
  await checkPagingWithNotices(page, new URL('/commit-batches', systemServer.adminURL), 'Batches', id(140), id(120))
})

test('paging tasks moves keyboard focus to the new page and keeps history scrolling local', async ({
  page,
  systemServer,
}) => {
  const policy = { ...defaultPolicy(10), initial_delay: '30s' }
  const task: TaskItem = {
    id: 141,
    type: 'upload_plan',
    operation: 'Prepare upload',
    status: 'running',
    presentation_status: 'running',
    subject_type: 'storage_content',
    subject_key: '141',
    retry_of_task_id: 140,
    retry_task_id: null,
    retryable: false,
    acknowledgeable: false,
    retry_count: 0,
    max_attempts: policy.max_attempts,
    available_at: timestamp,
    created_at: timestamp,
    updated_at: timestamp,
  }
  const more = Array.from({ length: 59 }, (_, i) => ({
    ...task,
    id: 142 + i,
    subject_key: String(142 + i),
    retry_of_task_id: null,
  }))
  await mockTaskList(page, [task, ...more])
  await mockTaskDetails(page, task, { policy })
  await page.route('**/api/v1/tasks/141/history*', (route) => {
    const cursor = Number(new URL(route.request().url()).searchParams.get('cursor')) || 142
    const tasks = Array.from({ length: 20 }, (_, i): TaskItem => {
      const id = cursor - i - 1
      return id === task.id
        ? task
        : {
            ...task,
            id,
            retry_of_task_id: id === 102 ? null : id - 1,
            status: 'failed',
            presentation_status: 'failed',
            superseded_at: timestamp,
            finished_at: timestamp,
            max_attempts: null,
          }
    })
    return route.fulfill({ json: { tasks, next_cursor: cursor === 142 ? 122 : undefined } })
  })
  const id = (number: number) => page.getByRole('row').nth(1).getByText(String(number), { exact: true })
  await checkPagingWithNotices(page, new URL('/tasks', systemServer.adminURL), 'Tasks', id(200), id(180))
  await button(page, 'Previous').click()
  await expect(id(200)).toBeInViewport()
  await button(page, 'Next').press('Enter')
  await expect(id(180)).toBeInViewport()
  await expect(page.getByRole('heading', { name: 'Tasks', exact: true })).toBeFocused()
  await button(page, 'Next').click()
  await button(page, 'Details for task 141').click()
  const dialog = page.getByRole('dialog')
  await expect(dialog.getByText('30s × 2, up to 5m0s')).toBeVisible()
  await dialog.getByRole('tab', { name: 'History' }).click()
  const position = await page.evaluate(() => window.scrollY)
  expect(position).toBeGreaterThan(0)
  await button(dialog, 'Next').click()
  await expect(button(dialog, 'Task 121')).toBeInViewport()
  await button(dialog, 'Previous').press('Enter')
  await expect(button(dialog, 'Task 141')).toBeInViewport()
  await expect(dialog.getByRole('heading')).toBeFocused()
  expect(await page.evaluate(() => window.scrollY)).toBe(position)
})

test('paging object versions scrolls the table without moving the bucket', async ({ page, systemServer }) => {
  const endpoint = `**/api/v1/buckets/${bucket}/objects`
  const item = { ...file, status: 'success', location: { cache: true, filecoin: true } } as const
  const folders = Array.from({ length: 49 }, (_, i) => ({ name: `folder-${i}/`, prefix: `folder-${i}/` }))
  await page.route(endpoint + '?*', (route) =>
    route.fulfill({ json: { folders, objects: [{ ...item, id: 1, current_version_id: 'v100' }], has_more: false } })
  )
  await page.route(endpoint + '/versions?*', (route) => {
    const second = new URL(route.request().url()).searchParams.has('version_marker')
    const versions = Array.from(
      { length: 50 },
      (_, i): ObjectVersionItem => ({
        ...item,
        version_id: `v${(second ? 50 : 100) - i}`,
        is_current: !second && i === 0,
        is_delete_marker: false,
      })
    )
    return route.fulfill({
      json: {
        versions,
        current_version_id: 'v100',
        has_more: !second,
        next_version_marker: second ? undefined : 'v51',
      },
    })
  })
  await createReadyBucket(page, systemServer.adminURL)
  await button(page, 'Actions for report.txt').click()
  await page.getByRole('menuitem', { name: 'Versions' }).click()
  const dialog = page.getByRole('dialog', { name: 'Object versions' })
  await button(dialog, 'Actions for v51').focus()
  const position = await page.evaluate(() => window.scrollY)
  expect(position).toBeGreaterThan(0)
  await button(dialog, 'Next').click()
  await expect(button(dialog, 'Actions for v50')).toBeInViewport()
  await button(dialog, 'Actions for v1').focus()
  await button(dialog, 'Previous').click()
  await expect(button(dialog, 'Actions for v100')).toBeInViewport()
  expect(await page.evaluate(() => window.scrollY)).toBe(position)
})
