import type { Route } from '@playwright/test'
import type { ObjectProvenance, TaskItem } from '../src/api/client'
import { createOwnedBucket, expect, signIn, test } from './fixtures'
import { defaultPolicy, mockTaskDetails, mockTaskList, retryTask } from './task-fixtures'

test('failed tasks retry through their task ID before and after acknowledgement', async ({ page, systemServer }) => {
  const failed: TaskItem = {
    id: 201,
    type: 'storage_pull',
    operation: 'Replicate data',
    status: 'failed',
    presentation_status: 'failed',
    subject_type: 'storage_copy',
    subject_key: '128',
    failure_reason: 'attempts_exhausted',
    retry_count: 11,
    max_attempts: null,
    retry_of_task_id: null,
    retryable: true,
    retry_task_id: 201,
    acknowledgeable: true,
    last_error: 'Could not complete replication after repeated attempts.',
    available_at: '2026-10-03T00:00:00Z',
    created_at: '2026-10-03T00:00:00Z',
    started_at: '2026-10-03T00:00:00Z',
    updated_at: '2026-10-03T00:02:13Z',
    finished_at: '2026-10-03T00:02:13Z',
  }
  const acknowledged: TaskItem = {
    ...failed,
    id: 199,
    subject_key: '127',
    retry_task_id: 199,
    acknowledgeable: false,
    acknowledged_at: '2026-10-03T00:03:00Z',
  }
  const rows = [failed, acknowledged]
  const reads = await mockTaskList(page, rows)
  const requests: string[] = []
  await page.route('**/api/v1/tasks/*/retry', (route) => {
    const path = new URL(route.request().url()).pathname
    expect(route.request().method()).toBe('POST')
    expect(route.request().postData()).toBeNull()
    requests.push(path)
    if (path === '/api/v1/tasks/201/retry') {
      rows.push(retryTask(failed, 202, 12))
      return route.fulfill({ status: 202, json: { task_id: 202 } })
    }
    acknowledged.retryable = false
    acknowledged.retry_task_id = null
    return route.fulfill({
      status: 409,
      json: { code: 'task_retry_unsupported', error: 'Provider replacement is in progress.' },
    })
  })
  await mockTaskDetails(page, failed)
  await signIn(page, systemServer.adminURL)
  await page.goto(new URL('/tasks?scope=work&status=failed', systemServer.adminURL).href)
  const retry = page.getByRole('button', { name: 'Retry', exact: true })
  await expect(retry).toBeVisible()
  await page.getByRole('button', { name: 'Details for task 201', exact: true }).click()
  const details = page.getByRole('dialog', { name: 'Replicate data', exact: true })
  await expect(details).toHaveAccessibleDescription('Task 201')
  await expect(details.getByRole('tab', { name: 'Overview', exact: true })).toHaveAttribute('aria-selected', 'true')
  await expect(details.getByRole('heading', { name: 'Current execution policy' })).toHaveCount(0)
  await expect(details.getByText('Scheduled retries', { exact: true }).locator('..')).toContainText('11')
  await expect(details.getByText('Automatic retries', { exact: true })).toHaveCount(0)
  await expect(details.getByRole('button', { name: 'Retry', exact: true })).toBeEnabled()
  await expect(details.getByText('Retry starts a new task with a fresh retry allowance.')).toBeVisible()
  await expect(details.getByRole('note', { name: `Task error: ${failed.last_error}` })).toBeVisible()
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
  const beforeRetry = reads.length
  await retry.click()
  await expect(retry).toHaveCount(0)
  await expect(page.getByText('No tasks found')).toBeVisible()
  expect(reads.length).toBeGreaterThan(beforeRetry)
  await page.getByRole('combobox', { name: 'Status', exact: true }).click()
  await page.getByRole('option', { name: 'All statuses', exact: true }).click()
  const original = page.getByRole('button', { name: 'Details for task 201', exact: true })
  const next = page.getByRole('button', { name: 'Details for task 202', exact: true })
  await expect(next).toBeVisible()
  await expect(original).toHaveCount(0)
  await expect(page.getByText('Queued', { exact: true })).toBeVisible()

  await page.getByRole('tab', { name: 'Closed', exact: true }).click()
  await page.getByRole('combobox', { name: 'Status', exact: true }).click()
  await page.getByRole('option', { name: 'Failed', exact: true }).click()
  await expect(original).toBeVisible()
  await expect(next).toHaveCount(0)
  await expect(page.getByRole('row').filter({ has: original }).getByRole('button', { name: 'Retry' })).toHaveCount(0)
  const archived = page.getByRole('row').filter({ hasText: 'Acknowledged' })
  await expect(archived.getByRole('button', { name: 'Retry', exact: true })).toBeEnabled()
  const beforeConflict = reads.length
  await retry.click()
  await expect(retry).toHaveCount(0)
  await expect(archived).toBeVisible()
  expect(reads.length).toBeGreaterThan(beforeConflict)
  expect(requests).toEqual(['/api/v1/tasks/201/retry', '/api/v1/tasks/199/retry'])
  await expect(page.getByText('Could not retry task 199', { exact: true })).toBeVisible()
  await expect(page.getByText('Provider replacement is in progress.', { exact: true })).toBeVisible()
})

test('open task details refresh execution, history and events until closed', async ({ page, systemServer }) => {
  let completed = false
  const reads = { detail: 0, history: 0, events: 0 }
  const task = (): TaskItem => ({
    id: 201,
    type: 'provider_upload_speed_test',
    operation: 'Test upload speed',
    subject_type: 'provider',
    subject_key: '101',
    status: completed ? 'completed' : 'running',
    presentation_status: completed ? 'completed' : 'running',
    retry_count: 0,
    max_attempts: completed ? null : 1,
    retry_of_task_id: null,
    retryable: false,
    retry_task_id: null,
    acknowledgeable: false,
    available_at: '2026-10-03T00:00:00Z',
    created_at: '2026-10-03T00:00:00Z',
    updated_at: completed ? '2026-10-03T00:00:10Z' : '2026-10-03T00:00:00Z',
    finished_at: completed ? '2026-10-03T00:00:10Z' : undefined,
  })
  const rows = [task()]
  await mockTaskList(page, rows)
  await page.route('**/api/v1/tasks/201', (route) => {
    reads.detail++
    return route.fulfill({ json: { task: task(), policy: completed ? null : defaultPolicy(1) } })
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
  rows[0] = task()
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

test('provenance retries replicas independently and reports each recovery on its own row', async ({
  page,
  systemServer,
}) => {
  await createOwnedBucket(page, systemServer.adminURL, 'copy-retry-e2e')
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
  const retried = new Set<number>()
  await page.route('**/api/v1/buckets/copy-retry-e2e/objects/provenance?*', (route) => {
    const versionID = new URL(route.request().url()).searchParams.get('version_id')
    if (!versionID) throw new Error('Provenance request is missing its version ID')
    const updatedAt = new Date().toISOString()
    const failed = 2 - retried.size
    const lastError = 'Storage provider could not copy the piece from provider 100'
    const provenance: ObjectProvenance = {
      version_id: versionID,
      state: 'replicating',
      status: 'syncing',
      requested_copies: 3,
      success_copies: 1,
      copy_health: {
        status: failed ? 'unavailable' : 'degraded',
        reason_codes: [failed ? 'copy_failed' : 'copy_pending', 'copy_under_replicated'],
        stale: false,
        last_checked_at: updatedAt,
        last_error: failed ? lastError : undefined,
        total_objects: 1,
        unhealthy_objects: 1,
        requested_copies: 3,
        readable_copies: 1,
        pending_copies: retried.size,
        failed_copies: failed,
        unknown_copies: 0,
      },
      copies: [0, 1, 2].map<ObjectProvenance['copies'][number]>((copyIndex) => {
        const committed = copyIndex === 2
        const pending = retried.has(copyIndex)
        const retryable = !committed && !pending
        return {
          tx_hash: null,
          confirmed_tx_hash: null,
          copy_id: 128 + copyIndex,
          copy_index: copyIndex,
          status: committed ? 'committed' : pending ? 'pending' : 'failed',
          last_error: retryable ? lastError : undefined,
          retryable,
          retry_task_id: retryable ? 201 - copyIndex : null,
          health: {
            status: committed ? 'available' : pending ? 'degraded' : 'unavailable',
            reason_codes: committed ? [] : [pending ? 'copy_pending' : 'copy_failed'],
            stale: false,
            last_checked_at: committed ? updatedAt : undefined,
            last_error: retryable ? lastError : undefined,
          },
          provider_id: String(101 + copyIndex),
          data_set_id: String(copyIndex + 1),
          piece_id: committed ? '1' : undefined,
          transfer_method: 'pull',
          retrieval_url: committed ? `https://provider-${101 + copyIndex}.example/pieces/1` : undefined,
          is_new_data_set: false,
        }
      }),
      updated_at: updatedAt,
    }
    return route.fulfill({ json: provenance })
  })
  const first = Promise.withResolvers<Route>()
  const calls: string[] = []
  await page.route('**/api/v1/tasks/*/retry', (route) => {
    const path = new URL(route.request().url()).pathname
    expect(route.request().method()).toBe('POST')
    calls.push(path)
    if (path === '/api/v1/tasks/201/retry') return first.resolve(route)
    expect(path).toBe('/api/v1/tasks/200/retry')
    if (calls.length === 2) return route.fulfill({ status: 500, json: { error: 'internal' } })
    retried.add(1)
    return route.fulfill({ status: 202, json: { task_id: 202 } })
  })
  const object = page.getByRole('row').filter({ hasText: 'retry.bin' })
  await object.getByRole('button', { name: 'Actions for retry.bin' }).click()
  await page.getByRole('menuitem', { name: 'Provenance' }).click()
  const provenance = page.getByRole('dialog', { name: 'Storage provenance' })
  const replica = (index: number) => provenance.getByRole('row').filter({ hasText: `Replica ${index}` })
  const retry = (index: number) => replica(index).getByRole('button', { name: 'Retry', exact: true })
  await expect(retry(1)).toBeVisible()
  await expect(provenance.getByText('Recovery', { exact: true })).toBeVisible()
  await retry(1).click()
  const held = await first.promise
  await expect(retry(1)).toBeDisabled()
  await expect(retry(2)).toBeEnabled()
  await retry(2).click()
  await expect(replica(2).getByRole('alert')).toHaveText('Could not retry. Refresh and try again.')
  await expect(replica(1).getByRole('alert')).toHaveCount(0)
  await retry(2).click()
  await expect(retry(2)).toHaveCount(0)
  await expect(replica(2).getByText('Waiting', { exact: true })).toBeVisible()
  await expect(retry(1)).toBeDisabled()
  retried.add(0)
  await held.fulfill({ status: 202, json: { task_id: 203 } })
  await expect(provenance.getByRole('button', { name: 'Retry', exact: true })).toHaveCount(0)
  await expect(replica(1).getByText('Waiting', { exact: true })).toBeVisible()
  await expect(provenance.getByText('Last error', { exact: true })).toHaveCount(0)
  await expect(provenance.getByRole('note', { name: /Last error:/ })).toHaveCount(0)
  expect(calls).toEqual(['/api/v1/tasks/201/retry', '/api/v1/tasks/200/retry', '/api/v1/tasks/200/retry'])
})
