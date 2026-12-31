import type { Page } from '@playwright/test'
import type { ObjectProvenance, TaskItem } from '../src/api/client'
import { expect, test } from './fixtures'

async function signIn(page: Page, adminURL: string) {
  await page.goto(adminURL)
  await page.getByLabel('Username').fill('admin')
  await page.getByLabel('Password').fill('system-test-admin-password')
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible()
}

test('failed tasks retry through their task ID before and after acknowledgement', async ({ page, systemServer }) => {
  let available = true
  let requests = 0
  let reads = 0
  let acknowledged = false
  const copyID = 128
  const failedTask = (): TaskItem => ({
    id: 201,
    type: 'storage_pull',
    operation: 'Replicate data',
    status: 'failed',
    presentation_status: 'failed',
    subject_type: 'storage_copy',
    subject_key: String(copyID),
    failure_reason: 'attempts_exhausted',
    retry_count: 5,
    max_attempts: 6,
    retry_of_task_id: null,
    retryable: available,
    retry_task_id: available ? 201 : null,
    acknowledgeable: !acknowledged,
    acknowledged_at: acknowledged ? '2026-10-03T00:03:00Z' : undefined,
    last_error: 'Storage provider 101 could not copy the piece from provider 100',
    available_at: '2026-10-03T00:00:00Z',
    created_at: '2026-10-03T00:00:00Z',
    started_at: '2026-10-03T00:00:00Z',
    updated_at: '2026-10-03T00:02:13Z',
    finished_at: '2026-10-03T00:02:13Z',
  })
  await page.route('**/api/v1/tasks?*', (route) => {
    reads++
    return route.fulfill({ json: { tasks: [failedTask()] } })
  })
  await page.route('**/api/v1/tasks/201/retry', (route) => {
    expect(route.request().method()).toBe('POST')
    requests++
    available = false
    return requests === 1
      ? route.fulfill({ status: 202, json: { task_id: 202 } })
      : route.fulfill({ status: 409, json: { code: 'no_source', error: 'replica cannot be retried' } })
  })
  await page.route('**/api/v1/tasks/201', (route) =>
    route.fulfill({
      json: {
        task: failedTask(),
        policy: {
          max_attempts: 6,
          initial_delay: '10s',
          maximum_delay: '5m0s',
          multiplier: 2,
          jitter: 0.2,
          invocation_timeout: '0s',
          observation_window: '0s',
          legacy: false,
        },
      },
    })
  )
  await page.route('**/api/v1/tasks/201/history*', (route) => route.fulfill({ json: { tasks: [failedTask()] } }))
  await page.route('**/api/v1/tasks/201/events*', (route) => route.fulfill({ json: { events: [] } }))
  await signIn(page, systemServer.adminURL)
  for (const viewed of [false, true]) {
    available = true
    acknowledged = viewed
    await page.goto(
      new URL(`/tasks?scope=${viewed ? 'history' : 'work'}&status=failed`, systemServer.adminURL).toString()
    )
    const retry = page.getByRole('button', { name: 'Retry', exact: true })
    await expect(retry).toBeVisible()
    if (!viewed) {
      await page.getByRole('button', { name: 'Details for task 201', exact: true }).click()
      const details = page.getByRole('dialog', { name: 'Replicate data', exact: true })
      await expect(details).toHaveAccessibleDescription('Task 201')
      await expect(details.getByRole('tab', { name: 'Overview', exact: true })).toHaveAttribute('aria-selected', 'true')
      await expect(details.getByRole('heading', { name: 'Current execution policy' })).toBeVisible()
      await expect(details.getByText('Attempt limit', { exact: true }).locator('..')).toContainText('6')
      await expect(details.getByText('Scheduled retries / current limit', { exact: true }).locator('..')).toContainText(
        '5 / 5'
      )
      await expect(details.getByText('Automatic retries', { exact: true }).locator('..')).toContainText('0 remaining')
      await expect(details.getByRole('note', { name: `Task error: ${failedTask().last_error}` })).toBeVisible()
      await details.getByRole('tab', { name: 'History', exact: true }).click()
      await expect(
        details.getByRole('tabpanel', { name: 'History', exact: true }).getByText('Task 201', { exact: true })
      ).toBeVisible()
      await details.getByRole('tab', { name: 'Events', exact: true }).click()
      await expect(details.getByText('No events recorded', { exact: true })).toBeVisible()
      await details.getByRole('button', { name: 'Close', exact: true }).click()
      await expect(details).toBeHidden()
      await page.getByRole('button', { name: 'Details for task 201', exact: true }).click()
      await expect(details.getByRole('tab', { name: 'Overview', exact: true })).toHaveAttribute('aria-selected', 'true')
      await details.getByRole('button', { name: 'Close', exact: true }).click()
      await expect(details).toBeHidden()
    }
    const previousReads = reads
    await retry.click()
    await expect(retry).toHaveCount(0)
    expect(reads).toBeGreaterThan(previousReads)
  }
  expect(requests).toBe(2)
  await expect(page.getByText('Could not retry task 201', { exact: true })).toBeVisible()
})

test('open task details refresh execution, history and events until closed', async ({ page, systemServer }) => {
  let completed = false
  const reads = { detail: 0, history: 0, events: 0 }
  const task = (): TaskItem => ({
    id: 201,
    type: 'provider_upload_speed_test',
    status: completed ? 'completed' : 'running',
    retry_count: 0,
    max_attempts: 1,
    retry_of_task_id: null,
    retryable: false,
    retry_task_id: null,
    acknowledgeable: false,
    available_at: '2026-10-03T00:00:00Z',
    created_at: '2026-10-03T00:00:00Z',
    updated_at: completed ? '2026-10-03T00:00:10Z' : '2026-10-03T00:00:00Z',
    finished_at: completed ? '2026-10-03T00:00:10Z' : undefined,
  })
  await page.route('**/api/v1/tasks?*', (route) => route.fulfill({ json: { tasks: [task()] } }))
  await page.route('**/api/v1/tasks/201', (route) => {
    reads.detail++
    return route.fulfill({ json: { task: task() } })
  })
  await page.route('**/api/v1/tasks/201/history*', (route) => {
    reads.history++
    return route.fulfill({ json: { tasks: [task()] } })
  })
  await page.route('**/api/v1/tasks/201/events*', (route) => {
    reads.events++
    return route.fulfill({
      json: {
        events: completed ? [{ sequence: 2, type: 'completed', created_at: '2026-10-03T00:00:10Z' }] : [],
      },
    })
  })
  await signIn(page, systemServer.adminURL)
  await page.clock.install()
  await page.goto(new URL('/tasks', systemServer.adminURL).toString())
  await page.getByRole('button', { name: 'Details for task 201', exact: true }).click()
  const details = page.getByRole('dialog', { name: 'Test upload speed', exact: true })
  await expect(details).toHaveAccessibleDescription('Task 201')
  await expect(details.getByText('Running', { exact: true })).toBeVisible()
  await expect.poll(() => Object.values(reads).every((count) => count > 0)).toBe(true)
  completed = true
  await page.clock.fastForward(10_000)
  await expect(details.getByText('Completed', { exact: true })).toBeVisible()
  await expect.poll(() => Object.values(reads).every((count) => count > 1)).toBe(true)
  await details.getByRole('tab', { name: 'History', exact: true }).click()
  await expect(
    details.getByRole('tabpanel', { name: 'History', exact: true }).getByText('Completed', { exact: true })
  ).toBeVisible()
  await details.getByRole('tab', { name: 'Events', exact: true }).click()
  await expect(
    details.getByRole('tabpanel', { name: 'Events', exact: true }).getByText('Completed', { exact: true })
  ).toBeVisible()
  await details.getByRole('button', { name: 'Close', exact: true }).click()
  await expect(details).toBeHidden()
  const closedReads = { ...reads }
  await page.clock.fastForward(30_000)
  expect(reads).toEqual(closedReads)
})

test('provenance retries a failed replica and shows its updated recovery state', async ({ page, systemServer }) => {
  await signIn(page, systemServer.adminURL)
  await page.getByRole('link', { name: 'Buckets', exact: true }).click()
  await page.getByRole('button', { name: 'Create bucket' }).first().click()
  const create = page.getByRole('dialog', { name: 'Create bucket' })
  await create.getByLabel('Bucket name').fill('copy-retry-e2e')
  await create.getByLabel('Owner').click()
  await page.getByRole('option', { name: 'SYSTEMTESTOWNER (User+)' }).click()
  await create.getByRole('button', { name: 'Create', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'copy-retry-e2e' })).toBeVisible()
  await page.getByRole('button', { name: 'Upload files', exact: true }).first().click()
  const upload = page.getByRole('dialog', { name: 'Upload files' })
  await upload.getByLabel('Files').setInputFiles({
    name: 'retry.bin',
    mimeType: 'application/octet-stream',
    buffer: Buffer.alloc(132_000, 'r'),
  })
  await upload.getByRole('button', { name: 'Upload', exact: true }).click()
  await expect(upload.getByText('Uploaded', { exact: true })).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(upload).toBeHidden()
  let retried = false
  await page.route('**/api/v1/buckets/copy-retry-e2e/objects/provenance?*', (route) => {
    const versionID = new URL(route.request().url()).searchParams.get('version_id')
    if (!versionID) throw new Error('Provenance request is missing its version ID')
    const updatedAt = new Date().toISOString()
    const reason = retried ? 'copy_pending' : 'copy_failed'
    const lastError = retried ? undefined : 'Storage provider 101 could not copy the piece from provider 100'
    const provenance: ObjectProvenance = {
      version_id: versionID,
      state: 'replicating',
      status: 'syncing',
      requested_copies: 3,
      success_copies: 2,
      copy_health: {
        status: retried ? 'degraded' : 'unavailable',
        reason_codes: [reason, 'copy_under_replicated'],
        stale: false,
        last_checked_at: updatedAt,
        last_error: lastError,
        total_objects: 1,
        unhealthy_objects: 1,
        requested_copies: 3,
        readable_copies: 2,
        pending_copies: retried ? 1 : 0,
        failed_copies: retried ? 0 : 1,
        unknown_copies: 0,
      },
      copies: [0, 1, 2].map<ObjectProvenance['copies'][number]>((copyIndex) => ({
        copy_id: 128 + copyIndex,
        copy_index: copyIndex,
        status: copyIndex === 0 ? (retried ? 'pending' : 'failed') : 'committed',
        last_error: copyIndex === 0 ? lastError : undefined,
        retryable: copyIndex === 0 && !retried,
        retry_task_id: copyIndex === 0 && !retried ? 201 : null,
        health: {
          status: copyIndex === 0 ? (retried ? 'degraded' : 'unavailable') : 'available',
          reason_codes: copyIndex === 0 ? [reason] : [],
          stale: false,
          last_checked_at: copyIndex === 0 ? undefined : updatedAt,
          last_error: copyIndex === 0 ? lastError : undefined,
        },
        provider_id: String(101 + copyIndex),
        data_set_id: String(copyIndex + 1),
        piece_id: copyIndex === 0 ? undefined : '1',
        transfer_method: 'pull',
        retrieval_url: copyIndex === 0 ? undefined : `https://provider-${101 + copyIndex}.example/pieces/1`,
        is_new_data_set: false,
      })),
      updated_at: updatedAt,
    }
    return route.fulfill({ json: provenance })
  })
  await page.route('**/api/v1/tasks/201/retry', (route) => {
    expect(new URL(route.request().url()).pathname).toBe('/api/v1/tasks/201/retry')
    expect(route.request().method()).toBe('POST')
    retried = true
    return route.fulfill({ status: 202, json: { task_id: 202 } })
  })
  const object = page.getByRole('row').filter({ hasText: 'retry.bin' })
  await object.getByRole('button', { name: 'Actions for retry.bin' }).click()
  await page.getByRole('menuitem', { name: 'Provenance' }).click()
  const provenance = page.getByRole('dialog', { name: 'Storage provenance' })
  const retry = provenance.getByRole('button', { name: 'Retry', exact: true })
  await expect(retry).toBeVisible()
  await expect(provenance.getByText('Recovery', { exact: true })).toBeVisible()
  await retry.click()
  await expect(retry).toHaveCount(0)
  expect(retried).toBe(true)
  await expect(provenance.getByText('Last error', { exact: true })).toHaveCount(0)
})
