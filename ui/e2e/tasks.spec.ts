import type { Locator, Page, Route } from '@playwright/test'
import type { CommitBatch, TaskEvents, TaskItem, TaskSubjectInfo } from '../src/api/client'
import { expect, holdAdminEvent, mockReadyDashboard, signIn, test } from './fixtures'
import { defaultPolicy, mockTaskDetails, mockTaskList, retryTask } from './task-fixtures'

const fileKey = 'projects/archive/2026/october/reports/a-complete-and-long-object-key.txt'
const subject: TaskSubjectInfo = {
  subject_type: 'storage_content',
  subject_key: '128',
  bucket: 'files',
  size: 1024,
  file: { key: fileKey, source: 'current', other_versions: 2 },
}

function task(id: number, status: 'running' | 'failed' | 'completed' = 'running', key = '128'): TaskItem {
  return {
    id,
    type: 'upload_plan',
    operation: 'Prepare upload',
    status,
    presentation_status: status,
    subject_type: 'storage_content',
    subject_key: key,
    retry_count: 0,
    max_attempts: status === 'running' ? 10 : null,
    retry_of_task_id: null,
    retry_task_id: null,
    retryable: false,
    acknowledgeable: status === 'failed',
    available_at: '2026-10-03T00:00:00Z',
    created_at: '2026-10-03T00:00:00Z',
    updated_at: '2026-10-03T00:02:13Z',
    started_at: '2026-10-03T00:00:00Z',
    finished_at: status === 'running' ? undefined : '2026-10-03T00:02:13Z',
  }
}

function upload(id: number, status: 'running' | 'failed' | 'completed', key = '128'): TaskItem {
  return { ...task(id, status, key), type: 'storage_store', operation: 'Upload data', subject_type: 'storage_copy' }
}

function pagedSubjects(firstPage: TaskItem[]) {
  const more = Array.from({ length: 20 - firstPage.length }, (_, i) => task(180 - i, 'running', String(500 + i)))
  return [...firstPage, ...more, task(99)]
}

async function openTasks(page: Page, adminURL: string, rows: TaskItem[]) {
  const requests = await mockTaskList(page, rows)
  await signIn(page, adminURL)
  await page.getByRole('link', { name: 'Tasks', exact: true }).click()
  await expect(page.getByRole('button', { name: /^Details for task / }).first()).toBeVisible()
  return requests
}

async function pauseClock(page: Page) {
  await page.clock.pauseAt(await page.evaluate(() => Date.now() + 1000))
}

async function blockServerEvents(page: Page) {
  await page.route('**/api/v1/events', (route) => route.fulfill({ status: 204 }))
}

test('an upload state event refreshes tasks before the next poll', async ({ page, systemServer }) => {
  const sendEvent = await holdAdminEvent(page)
  await page.clock.install()
  const settled = task(201, 'completed')
  const rows = [task(201)]
  await openTasks(page, systemServer.adminURL, rows)
  await pauseClock(page)
  const active = page.getByRole('button', { name: 'Details for task 201' })
  await expect(active).toBeVisible()
  rows[0] = settled
  const update = page.waitForResponse('**/api/v1/tasks?*')
  await sendEvent({
    topic: 'upload_state_changed',
    task_id: settled.id,
    task_type: settled.type,
    status: settled.status,
    subject_type: settled.subject_type,
    subject_key: settled.subject_key,
  })
  await (await update).finished()
  await page.clock.resume()
  await expect(active).toHaveCount(0)
  await expect(page.getByText('No tasks found')).toBeVisible()
})

test('Tasks and task details show the server fee warning only on the affected retry', async ({
  page,
  systemServer,
}) => {
  const warning = 'Your wallet may pay a transaction fee. The provider may still submit the earlier request.'
  const retirement: TaskItem = {
    ...task(201, 'failed'),
    type: 'storage_dataset_retire',
    operation: 'Terminate data set',
    subject_type: 'storage_data_set',
    acknowledgeable: true,
    retry_warning: warning,
  }
  const rows = [retirement, task(200, 'failed')]
  for (const row of rows) {
    row.retryable = true
    row.retry_task_id = row.id
    await mockTaskDetails(page, row)
  }
  await openTasks(page, systemServer.adminURL, rows)
  const checkRetry = async (view: Locator, message?: string) => {
    const retry = view.getByRole('button', { name: 'Retry', exact: true })
    await expect(retry).toBeVisible()
    await expect(retry).toHaveAccessibleDescription(message ?? '')
    if (message) {
      await expect(view.getByText(message, { exact: true })).toBeVisible()
      await expect(view.getByRole('alert')).toBeInViewport({ ratio: 1 })
    } else {
      await expect(view.getByRole('alert')).toHaveCount(0)
    }
  }
  for (const row of rows) {
    const open = page.getByRole('button', { name: `Details for task ${row.id}`, exact: true })
    await checkRetry(page.getByRole('row').filter({ has: open }), row.retry_warning)
    await open.click()
    const details = page.getByRole('dialog', { name: row.operation, exact: true })
    await checkRetry(details, row.retry_warning)
    await page.keyboard.press('Escape')
    await expect(details).toBeHidden()
  }
})

test('task details explain the current retry policy, independent limits and recorded provider exclusions', async ({
  page,
  systemServer,
}) => {
  const row: TaskItem = {
    ...task(201),
    type: 'storage_transfer_plan',
    operation: 'Prepare replica',
    subject_type: 'storage_copy',
    max_attempts: 6,
  }
  const policy = { ...defaultPolicy(6), wait_interval: '30s' }
  const events: TaskEvents = {
    events: [
      {
        sequence: 9,
        type: 'provider_selection',
        created_at: '2026-10-11T01:00:00Z',
        provider_selection: {
          tier: 'approved',
          has_trusted: false,
          requested_count: 3,
          eligible_count: 0,
          rejected_total: 3,
          rejected_omitted: 1,
          rejections: [
            { provider_id: '101', reason: 'observation_stale', observation_checked_at: '2026-10-10T01:00:00Z' },
            { provider_id: '102', reason: 'unknown_future_reason' },
          ],
        },
      },
    ],
  }
  await mockTaskDetails(page, row, { policy, events })
  await openTasks(page, systemServer.adminURL, [row])
  await page.getByRole('button', { name: 'Details for task 201', exact: true }).click()
  const details = page.getByRole('dialog')
  await expect(details.getByText('Attempt limit', { exact: true }).locator('..')).toContainText('6')
  await expect(details.getByText('Scheduled retries / current limit', { exact: true }).locator('..')).toContainText(
    '0 / 5'
  )
  await expect(details.getByText('Automatic retries', { exact: true }).locator('..')).toContainText('5 remaining')
  await expect(details.getByText('Current attempt', { exact: true })).toHaveCount(0)
  await expect(details.getByText('Enabled', { exact: true })).toHaveCount(0)
  await expect(details.getByRole('button', { name: 'Retry', exact: true })).toHaveCount(0)
  await details.getByRole('tab', { name: 'Events', exact: true }).click()
  await expect(details.getByText('Required tier: Approved', { exact: true })).toBeVisible()
  await expect(details.getByText('Eligible providers: 0 · Needed: 3', { exact: true })).toBeVisible()
  await details.getByText('Excluded providers (3)', { exact: true }).click()
  const exclusions = details.getByRole('table', { name: 'Provider exclusions' })
  await expect(exclusions).toContainText('Health information is out of date. Refresh this provider.')
  await expect(exclusions).toContainText('Provider unavailable')
  await expect(exclusions).not.toContainText('unknown_future_reason')
  await expect(details.getByText('1 more providers omitted.', { exact: true })).toBeVisible()
  await page.keyboard.press('Escape')
  row.status = 'pending'
  row.presentation_status = 'scheduled'
  row.retry_count = 1
  row.failure_reason = 'provider_unavailable'
  row.available_at = new Date(Date.now() + 60_000).toISOString()
  await page.reload()
  await page.getByRole('button', { name: 'Details for task 201', exact: true }).click()
  await expect(details.getByText('Automatic retries', { exact: true }).locator('..')).toContainText('4 remaining')
  await expect(details.getByText('Scheduled retries / current limit', { exact: true }).locator('..')).toContainText(
    '1 / 5'
  )
  await expect(details.getByText(/^Next retry:/)).toBeVisible()
  row.status = 'running'
  row.presentation_status = 'running'
  row.retry_count = 5
  row.available_at = row.created_at
  await page.reload()
  await page.getByRole('button', { name: 'Details for task 201', exact: true }).click()
  await expect(details.getByRole('heading', { name: 'Current execution policy' })).toBeVisible()
  await expect(details.getByText('Scheduled retries / current limit', { exact: true }).locator('..')).toContainText(
    '5 / 5'
  )
  await expect(details.getByText('Automatic retries', { exact: true }).locator('..')).toContainText('0 remaining')
  await expect(details.getByText(/^Next retry:/)).toHaveCount(0)
})

test('Open and Closed preserve operation but reset status and pagination in both directions', async ({
  page,
  systemServer,
}) => {
  await blockServerEvents(page)
  const rows = Array.from({ length: 21 }, (_, i) => {
    const closed = { acknowledged_at: '2026-10-03T00:03:00Z', acknowledgeable: false }
    return [
      upload(119 - i, 'failed', String(119 - i)),
      { ...task(219 - i, 'failed', String(219 - i)), ...closed },
      { ...upload(319 - i, 'failed', String(319 - i)), ...closed },
      task(419 - i, 'failed', String(419 - i)),
    ]
  }).flat()
  const requests = await openTasks(page, systemServer.adminURL, rows)
  const operation = page.getByRole('combobox', { name: 'Operation', exact: true })
  const status = page.getByRole('combobox', { name: 'Status', exact: true })
  for (const [tab, scope, label, type, cursor] of [
    ['Closed', 'history', 'Upload data', 'storage_store', 100],
    ['Open', 'work', 'Prepare upload', 'upload_plan', 200],
  ] as const) {
    await operation.click()
    await page.getByRole('option', { name: label, exact: true }).click()
    await expect.poll(() => requests.at(-1)?.get('type')).toBe(type)
    await status.click()
    await page.getByRole('option', { name: 'Failed', exact: true }).click()
    await expect.poll(() => requests.at(-1)?.get('status')).toBe('failed')
    const boundary = page.getByRole('button', { name: `Details for task ${cursor}`, exact: true })
    await expect(boundary).toBeVisible()
    await page.getByRole('button', { name: 'Next', exact: true }).click()
    await expect.poll(() => requests.at(-1)?.get('cursor')).toBe(String(cursor))
    await expect(page.getByRole('button', { name: `Details for task ${cursor - 1}`, exact: true })).toBeVisible()
    await expect(boundary).toHaveCount(0)
    const first = requests.length
    await page.getByRole('tab', { name: tab, exact: true }).click()
    await expect.poll(() => requests.slice(first).some((params) => params.get('scope') === scope)).toBe(true)
    const afterSwitch = requests.slice(first).find((params) => params.get('scope') === scope)
    expect(afterSwitch?.get('type')).toBe(type)
    expect(afterSwitch?.has('status')).toBe(false)
    expect(afterSwitch?.has('cursor')).toBe(false)
    await expect(operation).toHaveText(label)
    await expect(status).toHaveText('All statuses')
    await expect(page.getByRole('button', { name: 'Previous', exact: true })).toBeDisabled()
  }
})

test('Open and Closed preserve Retry and round navigation', async ({ page, systemServer }) => {
  const work = task(198, 'failed', '127')
  const acknowledged = task(199, 'failed')
  acknowledged.acknowledged_at = '2026-10-03T00:03:00Z'
  acknowledged.acknowledgeable = false
  acknowledged.retryable = true
  acknowledged.retry_task_id = 199
  const rows = [
    work,
    acknowledged,
    task(197, 'completed', '130'),
    ...Array.from({ length: 20 }, (_, i) => task(118 - i, 'running', String(118 - i))),
  ]
  let retried = false
  await page.route('**/api/v1/tasks/acknowledge/preview*', (route) =>
    route.fulfill({ json: { count: 1, as_of: '2026-10-03T00:03:00Z' } })
  )
  const requests = await openTasks(page, systemServer.adminURL, rows)
  await page.getByRole('button', { name: 'Next', exact: true }).click()
  await expect.poll(() => requests.at(-1)?.get('cursor')).toBe('100')
  await expect(page.getByRole('button', { name: 'Details for task 99', exact: true })).toBeVisible()
  await expect(page.getByRole('button', { name: 'Details for task 100', exact: true })).toHaveCount(0)
  await page.getByRole('combobox', { name: 'Status', exact: true }).click()
  await page.getByRole('option', { name: 'Failed', exact: true }).click()
  await expect(page.getByRole('button', { name: 'Acknowledge all', exact: true })).toBeVisible()
  await page.getByRole('button', { name: 'Acknowledge all', exact: true }).click()
  const acknowledge = page.getByRole('alertdialog', { name: 'Acknowledge failed tasks' })
  await expect(acknowledge).toContainText('1 failed task will move to Closed.')
  await expect(acknowledge).toContainText('Their results and Retry availability remain unchanged.')
  await acknowledge.getByRole('button', { name: 'Cancel', exact: true }).click()
  await page.getByRole('tab', { name: 'Closed', exact: true }).click()
  await expect.poll(() => requests.at(-1)?.get('scope')).toBe('history')
  expect(requests.at(-1)?.has('status')).toBe(false)
  expect(requests.at(-1)?.has('cursor')).toBe(false)
  await expect(page).toHaveURL(/scope=history/)
  await expect(page.getByRole('button', { name: 'Acknowledge all', exact: true })).toHaveCount(0)
  await expect(page.getByText('Completed', { exact: true })).toBeVisible()
  await expect(page.getByText('Acknowledged', { exact: true })).toBeVisible()
  await page.getByRole('combobox', { name: 'Status', exact: true }).click()
  await expect(page.getByRole('option', { name: 'Running', exact: true })).toHaveCount(0)
  await page.getByRole('option', { name: 'Failed', exact: true }).click()
  await expect(page.getByText('Completed', { exact: true })).toHaveCount(0)
  const completed = task(200, 'completed')
  completed.retry_of_task_id = acknowledged.id
  await page.route('**/api/v1/tasks/199/retry', (route) => {
    expect(route.request().method()).toBe('POST')
    expect(route.request().postData()).toBeNull()
    retried = true
    rows.push(retryTask(acknowledged, completed.id, 10))
    return route.fulfill({ status: 202, json: { task_id: completed.id } })
  })
  await page.getByRole('button', { name: 'Retry', exact: true }).click()
  await expect(page.getByRole('button', { name: 'Retry', exact: true })).toHaveCount(0)
  expect(retried).toBe(true)
  await page.getByRole('tab', { name: 'Open', exact: true }).click()
  await expect(page.getByRole('button', { name: 'Details for task 200', exact: true })).toBeVisible()
  await expect(page.getByRole('button', { name: 'Details for task 199', exact: true })).toHaveCount(0)
  await expect(page.getByText('Queued', { exact: true })).toBeVisible()
  rows[rows.length - 1] = completed
  await page.getByRole('tab', { name: 'Closed', exact: true }).click()
  await expect(page.getByRole('button', { name: 'Details for task 200', exact: true })).toBeVisible()
  const history = [completed, acknowledged]
  for (const item of history) await mockTaskDetails(page, item, { history })
  await page.getByRole('button', { name: 'Details for task 199', exact: true }).click()
  const details = page.getByRole('dialog')
  await details.getByRole('tab', { name: 'History', exact: true }).click()
  await details.getByRole('button', { name: 'Task 200', exact: true }).click()
  await expect(details).toHaveAccessibleDescription('Task 200')
  await expect(details.getByRole('heading', { name: completed.operation, exact: true })).toBeVisible()
  await expect(details.getByText('Completed', { exact: true }).first()).toBeVisible()
})

test('pending task retries stay with their targets across filters and report out-of-order results', async ({
  page,
  systemServer,
}) => {
  const first = { ...upload(201, 'failed'), retryable: true, retry_task_id: 201 }
  const closed: TaskItem = {
    ...upload(103, 'failed', '127'),
    retryable: true,
    retry_task_id: 103,
    acknowledged_at: '2026-10-03T00:03:00Z',
    acknowledgeable: false,
  }
  const rows = [first, closed]
  const delayed = Promise.withResolvers<Route>()
  const requests: string[] = []
  await page.route('**/api/v1/tasks/*/retry', (route) => {
    expect(route.request().method()).toBe('POST')
    const path = new URL(route.request().url()).pathname
    requests.push(path)
    if (path === '/api/v1/tasks/201/retry') return delayed.resolve(route)
    closed.retryable = false
    closed.retry_task_id = null
    return route.fulfill({ status: 409, json: { code: 'task_retry_unsupported', error: 'Object has been deleted.' } })
  })
  await mockTaskDetails(page, first)
  await openTasks(page, systemServer.adminURL, rows)
  const retry = page.getByRole('button', { name: 'Retry', exact: true })
  await retry.click()
  const pending = await delayed.promise
  await expect(retry).toBeDisabled()
  await page.getByRole('tab', { name: 'Closed', exact: true }).click()
  await expect(page.getByRole('button', { name: 'Details for task 103', exact: true })).toBeVisible()
  await expect(retry).toBeEnabled()
  await retry.click()
  await expect(page.getByText('Could not retry task 103', { exact: true })).toBeVisible()
  await expect(page.getByText('Object has been deleted.', { exact: true })).toBeVisible()
  await expect(retry).toHaveCount(0)
  await page.getByRole('tab', { name: 'Open', exact: true }).click()
  await expect(retry).toBeDisabled()
  await page.getByRole('button', { name: 'Details for task 201', exact: true }).click()
  const details = page.getByRole('dialog')
  await expect(details.getByRole('button', { name: 'Retry', exact: true })).toBeDisabled()
  await page.keyboard.press('Escape')
  rows.push(retryTask(first, 202, 10))
  await pending.fulfill({ status: 202, json: { task_id: 202 } })
  await expect(page.getByText('Retry started for task 201', { exact: true })).toBeVisible()
  await expect(page.getByRole('button', { name: 'Details for task 202', exact: true })).toBeVisible()
  expect(requests).toEqual(['/api/v1/tasks/201/retry', '/api/v1/tasks/103/retry'])
})

test('a retry failure stays inline while its task details remain open', async ({ page, systemServer }) => {
  const first = { ...upload(201, 'failed'), retryable: true, retry_task_id: 201 }
  await blockServerEvents(page)
  await mockTaskDetails(page, first)
  await page.route('**/api/v1/tasks/201/retry', (route) => route.fulfill({ status: 500, json: { error: 'internal' } }))
  await openTasks(page, systemServer.adminURL, [first])
  await page.getByRole('button', { name: 'Details for task 201' }).click()
  const details = page.getByRole('dialog')
  await details.getByRole('button', { name: 'Retry', exact: true }).click()
  await expect(details.getByRole('alert')).toHaveText('Could not retry. Refresh and try again.')
  await expect(page.getByText('Could not retry task 201', { exact: true })).toHaveCount(0)
})

test('a retry conflict follows its task after closing details and retrying another row', async ({
  page,
  systemServer,
}) => {
  const first: TaskItem = { ...upload(201, 'failed'), retryable: true, retry_task_id: 201 }
  const second: TaskItem = { ...upload(200, 'failed', '127'), retryable: true, retry_task_id: 200 }
  const rows = [first, second]
  const delayed = Promise.withResolvers<Route>()
  await blockServerEvents(page)
  await mockTaskDetails(page, first)
  await page.route('**/api/v1/tasks/201/retry', (route) => delayed.resolve(route))
  await page.route('**/api/v1/tasks/200/retry', (route) => {
    rows.push(retryTask(second, 202, 10))
    return route.fulfill({ status: 202, json: { task_id: 202 } })
  })
  await openTasks(page, systemServer.adminURL, rows)
  const open = (id: number) => page.getByRole('button', { name: `Details for task ${id}`, exact: true })
  const retry = (id: number) =>
    page
      .getByRole('row')
      .filter({ has: open(id) })
      .getByRole('button', { name: 'Retry', exact: true })
  await open(201).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Retry', exact: true }).click()
  const pending = await delayed.promise
  await page.keyboard.press('Escape')
  await expect(retry(201)).toBeDisabled()
  await retry(200).click()
  await expect(page.getByText('Retry started for task 200', { exact: true })).toBeVisible()
  await expect(open(202)).toBeVisible()
  await expect(retry(201)).toBeDisabled()
  first.retryable = false
  first.retry_task_id = null
  await pending.fulfill({ status: 409, json: { code: 'task_retry_unsupported', error: 'Object has been deleted.' } })
  await expect(retry(201)).toHaveCount(0)
  await expect(open(201)).toBeVisible()
  await expect(page.getByText('Could not retry task 201', { exact: true })).toBeVisible()
  await expect(page.getByText('Object has been deleted.', { exact: true })).toBeVisible()
})

test('Batches shares only the pending retry for the same task with Tasks', async ({ page, systemServer }) => {
  await blockServerEvents(page)
  const tasks = [201, 200].map(
    (id): TaskItem => ({
      ...task(id, 'failed', `batch-${id}`),
      type: 'storage_commit',
      operation: 'Commit batch',
      subject_type: 'storage_commit_request',
      failure_reason: 'attempts_exhausted',
      retry_count: 5,
      retryable: true,
      retry_task_id: id,
      last_error: 'Could not complete the batch after repeated attempts.',
    })
  )
  const batches = tasks.map(
    (item): CommitBatch => ({
      request_id: `batch-${item.id}`,
      status: 'submitted',
      bucket_name: 'files',
      provider_id: '101',
      provider_name: null,
      data_set_id: '1',
      data_set_row_id: 1,
      member_count: 1,
      max_pieces: 32,
      total_bytes: 100,
      oldest_ready_at: item.created_at,
      collection_deadline: item.created_at,
      seal_requested_at: null,
      sealed_at: item.created_at,
      submitted_at: item.created_at,
      confirmed_at: null,
      created_at: item.created_at,
      can_seal: false,
      task_id: item.id,
      task_status: item.status,
      status_message: null,
      last_error: item.last_error ?? null,
      tx_hash: null,
      confirmed_tx_hash: null,
    })
  )
  await page.route('**/api/v1/commit-batches?*', (route) => {
    const status = new URL(route.request().url()).searchParams.get('status')
    return route.fulfill({ json: { batches: batches.filter((batch) => !status || batch.status === status) } })
  })
  for (const batch of batches) {
    await page.route(`**/api/v1/commit-batches/${batch.request_id}`, (route) =>
      route.fulfill({
        json: {
          ...batch,
          task: tasks.find((item) => item.id === batch.task_id),
          members: [{ content_id: 12, piece_cid: 'bafy-piece-1', size: 100, file: null }],
        },
      })
    )
  }
  const pending = Promise.withResolvers<Route>()
  let retries = 0
  await page.route('**/api/v1/tasks/201/retry', (route) => {
    retries++
    pending.resolve(route)
  })
  await openTasks(page, systemServer.adminURL, tasks)
  const source = page.getByRole('row').filter({ has: page.getByRole('button', { name: 'Details for task 201' }) })
  await source.getByRole('button', { name: 'Retry', exact: true }).click()
  const request = await pending.promise
  await page.getByRole('link', { name: 'Batches', exact: true }).click()
  await page.getByRole('combobox', { name: 'Status', exact: true }).click()
  await page.getByRole('option', { name: 'All statuses', exact: true }).click()
  const retry = page.getByRole('dialog').getByRole('button', { name: 'Retry', exact: true })
  await page.getByRole('button', { name: 'Details for batch batch-201' }).click()
  await expect(retry).toBeDisabled()
  await retry.click({ force: true })
  await page.keyboard.press('Escape')
  await page.getByRole('button', { name: 'Details for batch batch-200' }).click()
  await expect(retry).toBeEnabled()
  await request.fulfill({
    status: 409,
    json: { code: 'task_retry_unsupported', error: 'Retry is unavailable for this task.' },
  })
  await expect(page.getByText('Could not retry task 201', { exact: true })).toBeVisible()
  await expect(retry).toBeEnabled()
  expect(retries).toBe(1)
})

for (const action of ['acknowledge', 'retry'] as const) {
  test(`Closed refreshes after ${action} finishes during its first read`, async ({ page, systemServer }) => {
    await blockServerEvents(page)
    const row = task(201, 'failed')
    if (action === 'retry') {
      row.retryable = true
      row.retry_task_id = row.id
    }
    const rows = [row]
    const pending = Promise.withResolvers<Route>()
    const closed = Promise.withResolvers<Route>()
    await page.route(`**/api/v1/tasks/201/${action}`, (route) => pending.resolve(route))
    const reads = await openTasks(page, systemServer.adminURL, rows)
    await page.route(/\/api\/v1\/tasks\?.*scope=history\b/, (route) => closed.resolve(route), { times: 1 })
    await page.getByRole('button', { name: action === 'retry' ? 'Retry' : 'Acknowledge', exact: true }).click()
    const request = await pending.promise
    await page.getByRole('tab', { name: 'Closed', exact: true }).click()
    const stale = await closed.promise
    if (action === 'retry') {
      rows.push(retryTask(row, 202, 10))
      await request.fulfill({ status: 202, json: { task_id: 202 } })
      await expect(page.getByText('Retry started for task 201', { exact: true })).toBeVisible()
    } else {
      row.acknowledged_at = '2026-10-03T00:03:00Z'
      row.acknowledgeable = false
      await request.fulfill({ json: { status: 'acknowledged' } })
      await expect(page.getByText('Task 201 acknowledged', { exact: true })).toBeVisible()
    }
    await stale.fulfill({ json: { tasks: [] } })
    await expect(page.getByRole('button', { name: 'Details for task 201', exact: true })).toBeVisible()
    expect(reads.filter((params) => params.get('scope') === 'history')).toHaveLength(1)
  })
}

test('acknowledging one failed task leaves the others actionable during refresh', async ({ page, systemServer }) => {
  const first = task(201, 'failed')
  const other = task(200, 'failed', '129')
  const delayed = Promise.withResolvers<Route>()
  const requests: string[] = []
  await page.route('**/api/v1/tasks/*/acknowledge', (route) => {
    const path = new URL(route.request().url()).pathname
    requests.push(path)
    if (path === '/api/v1/tasks/201/acknowledge') return delayed.resolve(route)
    other.acknowledgeable = false
    other.acknowledged_at = '2026-10-03T00:03:00Z'
    return route.fulfill({ json: { status: 'acknowledged' } })
  })
  await openTasks(page, systemServer.adminURL, [first, other])
  const acknowledge = (id: number) =>
    page
      .getByRole('row')
      .filter({ has: page.getByRole('button', { name: `Details for task ${id}`, exact: true }) })
      .getByRole('button', { name: 'Acknowledge', exact: true })
  await acknowledge(201).click()
  const pending = await delayed.promise
  await expect(acknowledge(201)).toBeDisabled()
  await expect(acknowledge(200)).toBeEnabled()
  await acknowledge(200).click()
  await expect(page.getByText('Task 200 acknowledged', { exact: true })).toBeVisible()
  await expect(acknowledge(200)).toHaveCount(0)
  await expect(acknowledge(201)).toBeDisabled()
  first.acknowledgeable = false
  first.acknowledged_at = '2026-10-03T00:04:00Z'
  await pending.fulfill({ json: { status: 'acknowledged' } })
  await expect(page.getByText('Task 201 acknowledged', { exact: true })).toBeVisible()
  await expect(page.getByText('No tasks found')).toBeVisible()
  expect(requests).toEqual(['/api/v1/tasks/201/acknowledge', '/api/v1/tasks/200/acknowledge'])
})

test('task details start each tab at the newest entry but keep focus and scroll when polling', async ({
  page,
  systemServer,
}) => {
  await page.clock.install()
  await blockServerEvents(page)
  const row = { ...task(201, 'failed'), retry_of_task_id: 200, retry_count: 9 }
  const rounds = Array.from({ length: 19 }, (_, i) => ({
    ...task(200 - i, 'failed'),
    retry_of_task_id: i === 18 ? null : 199 - i,
    superseded_at: row.created_at,
  }))
  const events: TaskEvents = {
    events: Array.from({ length: 20 }, (_, i) => ({
      sequence: 20 - i,
      type: i === 0 ? 'failed' : 'waiting',
      attempt: Math.max(1, 10 - Math.ceil(i / 2)),
      created_at: row.updated_at,
    })),
  }
  await mockTaskDetails(page, row, { history: [row, ...rounds], events })
  await openTasks(page, systemServer.adminURL, [row])
  await page.getByRole('button', { name: 'Details for task 201' }).click()
  const details = page.getByRole('dialog')
  const history = details.getByRole('tab', { name: 'History', exact: true })
  await history.click()
  const top = details.getByRole('button', { name: 'Task 201', exact: true })
  const last = details.getByRole('button', { name: 'Task 182', exact: true })
  await expect(top).toBeInViewport({ ratio: 1 })
  await last.focus()
  await expect(last).toBeInViewport({ ratio: 1 })
  await expect(top).not.toBeInViewport()
  const viewport = details.locator('[data-slot="scroll-area-viewport"]')
  const position = await viewport.evaluate((element) => element.scrollTop)
  expect(position).toBeGreaterThan(0)
  const refresh = page.waitForResponse('**/api/v1/tasks/201/history*')
  await page.clock.fastForward(10_001)
  await (await refresh).finished()
  await expect(last).toBeFocused()
  expect(await viewport.evaluate((element) => element.scrollTop)).toBe(position)
  await details.getByRole('tab', { name: 'Events', exact: true }).click()
  const newest = details.getByText('Attempt 10', { exact: true })
  await expect(newest).toBeInViewport({ ratio: 1 })
  await viewport.evaluate((element) => element.scrollTo(0, element.scrollHeight))
  await expect(newest).not.toBeInViewport()
  await history.click()
  await expect(top).toBeInViewport({ ratio: 1 })
})

test('refreshing task details retains keyboard focus on the copy button', async ({ page, systemServer }) => {
  await page.clock.install()
  await blockServerEvents(page)
  const row = task(201)
  row.status_message = 'Checking storage transfer'
  await openTasks(page, systemServer.adminURL, [row])
  const copy = page.getByRole('button', { name: 'Copy Task details', exact: true })
  await copy.focus()
  await expect(copy).toBeFocused()
  row.status_message = 'Waiting for provider'
  await page.clock.fastForward(10_001)
  await expect(page.getByRole('note', { name: 'Task details: Waiting for provider' })).toBeVisible()
  await expect(copy).toBeFocused()
})

test('task details keep historical errors separate and show the actual upload start', async ({
  page,
  systemServer,
}) => {
  const row = upload(201, 'completed')
  row.created_at = '2026-10-02T23:30:00Z'
  row.status_message = 'Checking storage transfer'
  row.last_error = 'Previous request failed'
  const current = upload(202, 'running')
  current.started_at = undefined
  current.status_message = row.status_message
  current.last_error = row.last_error
  await openTasks(page, systemServer.adminURL, [row, current])
  await page.getByRole('tab', { name: 'Closed', exact: true }).click()
  const tableRow = page
    .getByRole('row')
    .filter({ has: page.getByRole('button', { name: 'Replica #128', exact: true }) })
  await expect(tableRow.getByText('Checking storage transfer', { exact: true })).toBeVisible()
  await expect(tableRow.getByText('Previous request failed', { exact: true })).not.toBeVisible()
  await tableRow.getByText('Last error', { exact: true }).click()
  await expect(tableRow.getByText('Previous request failed', { exact: true })).toBeVisible()
  await tableRow.getByRole('cell').nth(4).locator('span').hover()
  await expect(page.getByRole('tooltip').getByText('Created', { exact: true })).toBeVisible()
  await expect(page.getByRole('tooltip').getByText('Upload started', { exact: true })).toBeVisible()
  await expect(tableRow.getByText('2m 13s', { exact: true })).toBeVisible()
  await tableRow.getByText('Last error', { exact: true }).click()
  await page.getByRole('tab', { name: 'Open', exact: true }).click()
  await expect(tableRow.getByText('Checking storage transfer', { exact: true })).toBeVisible()
  await expect(tableRow.getByText('Previous request failed', { exact: true })).not.toBeVisible()
  await expect(tableRow.getByText('2m 13s', { exact: true })).toHaveCount(0)
  Object.assign(current, upload(202, 'failed'))
  await page.getByRole('button', { name: 'Refresh', exact: true }).click()
  await expect(tableRow.getByText('Previous request failed', { exact: true })).toBeVisible()
  await expect(tableRow.getByText('Last error', { exact: true })).toHaveCount(0)
})

test('tasks without an actual start hide the start time and duration', async ({ page, systemServer }) => {
  const running = upload(201, 'running')
  running.started_at = undefined
  running.finished_at = undefined
  const completed = upload(200, 'completed', '129')
  completed.started_at = undefined
  await openTasks(page, systemServer.adminURL, [running, completed])
  const rows = page.getByRole('row')
  for (const [tab, key] of [
    ['Open', '128'],
    ['Closed', '129'],
  ] as const) {
    await page.getByRole('tab', { name: tab, exact: true }).click()
    const row = rows.filter({ has: page.getByRole('button', { name: `Replica #${key}`, exact: true }) })
    await expect(row.getByRole('cell').nth(5)).toHaveText('—')
  }
  await page.getByRole('tab', { name: 'Open', exact: true }).click()
  await rows
    .filter({ has: page.getByRole('button', { name: 'Replica #128', exact: true }) })
    .getByRole('cell')
    .nth(4)
    .locator('span')
    .hover()
  await expect(page.getByRole('tooltip').getByText('Created', { exact: true })).toBeVisible()
  await expect(page.getByRole('tooltip').getByText('Upload started', { exact: true })).toHaveCount(0)
})

test('subject popovers close on the next mouse or keyboard click after dragging away', async ({
  page,
  systemServer,
}) => {
  await mockReadyDashboard(page)
  await page.route('**/api/v1/task-subjects/**', (route) => route.fulfill({ json: subject }))
  await openTasks(page, systemServer.adminURL, [task(201)])
  const trigger = page.getByRole('button', { name: 'Content #128', exact: true })
  const heading = page.getByRole('heading', { name: 'Tasks', exact: true })
  for (const closeWith of ['mouse', 'keyboard'] as const) {
    await heading.hover()
    await trigger.hover()
    await expect(page.getByRole('tooltip').getByText(fileKey)).toBeVisible()
    // Raw mouse presses reuse the previous coordinates.
    await trigger.hover()
    await page.mouse.down()
    await expect(page.getByRole('dialog').getByText(fileKey)).toBeVisible()
    await heading.hover()
    await page.mouse.up()
    await expect(page.getByRole('dialog')).toBeVisible()
    if (closeWith === 'mouse') {
      await trigger.click()
    } else {
      await trigger.focus()
      await page.keyboard.press('Enter')
    }
    await expect(page.getByRole('dialog')).toHaveCount(0)
    await expect(page.getByRole('tooltip')).toHaveCount(0)
  }
})

test('task subjects load on demand and reuse data across overlays, refreshes, and pages', async ({
  page,
  systemServer,
}) => {
  await page.clock.install()
  const requests: string[] = []
  let failed = false
  await page.route('**/api/v1/task-subjects/**', async (route) => {
    const key = route.request().url().split('/').at(-1) ?? ''
    requests.push(key)
    if (key === '129' && !failed) {
      failed = true
      await route.fulfill({ status: 500, json: { error: 'internal' } })
    } else {
      await route.fulfill({
        json: {
          ...subject,
          subject_key: key,
          file: {
            ...subject.file,
            other_versions: key === '128' && requests.filter((value) => value === key).length > 1 ? 3 : 2,
          },
        },
      })
    }
  })
  await blockServerEvents(page)
  await openTasks(
    page,
    systemServer.adminURL,
    pagedSubjects([task(201, 'failed'), task(200, 'failed'), task(199, 'failed', '129')])
  )
  expect(requests).toEqual([])
  await expect(page.getByText('2m 13s', { exact: true })).toHaveCount(3)
  await pauseClock(page)
  const first = page.getByRole('button', { name: 'Content #128', exact: true }).first()
  const second = page.getByRole('button', { name: 'Content #128', exact: true }).nth(1)
  await first.hover()
  await page.clock.runFor(199)
  await page.mouse.move(0, 0)
  expect(requests).toEqual([])
  await second.hover()
  await page.clock.runFor(199)
  await page.getByRole('button', { name: 'Content #129', exact: true }).hover()
  await page.clock.runFor(199)
  await page.mouse.move(0, 0)
  expect(requests).toEqual([])
  await first.hover()
  await page.clock.runFor(201)
  await page.clock.resume()
  await expect(page.getByRole('tooltip').getByText(fileKey)).toBeVisible()
  expect(requests).toEqual(['128'])
  await first.click()
  await expect(page.getByRole('dialog').getByText(fileKey)).toBeVisible()
  await expect(page.getByRole('tooltip')).toHaveCount(0)
  expect(requests).toEqual(['128'])
  await page.keyboard.press('Escape')
  await expect(page.getByRole('dialog')).toHaveCount(0)
  await page.clock.runFor(201)
  await expect(page.getByRole('tooltip')).toHaveCount(0)
  await second.click()
  await expect(page.getByRole('dialog').getByText('2 other linked versions', { exact: true })).toBeVisible()
  expect(requests).toEqual(['128'])
  await page.keyboard.press('Escape')
  await pauseClock(page)
  await page.getByRole('button', { name: 'Content #129', exact: true }).hover()
  await page.clock.runFor(199)
  await page.mouse.move(0, 0)
  expect(requests).toEqual(['128'])
  await page.clock.resume()
  const third = page.getByRole('button', { name: 'Content #129', exact: true })
  await third.focus()
  await expect(
    page.getByText('Could not load information. Close and reopen to try again.', { exact: true })
  ).toBeVisible()
  expect(requests).toEqual(['128', '129'])
  await page.getByRole('button', { name: 'Refresh', exact: true }).focus()
  await third.focus()
  await expect(page.getByRole('tooltip').getByText(fileKey)).toBeVisible()
  expect(requests).toEqual(['128', '129', '129'])
  await page.getByRole('button', { name: 'Refresh', exact: true }).focus()
  await page.clock.runFor(60_001)
  expect(requests).toEqual(['128', '129', '129'])
  await first.click()
  await expect.poll(() => requests.length).toBe(4)
  await expect(page.getByRole('dialog').getByText('3 other linked versions', { exact: true })).toBeVisible()
  await page.keyboard.press('Escape')
  await page.getByRole('button', { name: 'Next', exact: true }).click()
  await expect(page.getByRole('button', { name: 'Content #128', exact: true })).toHaveCount(1)
  await page.getByRole('button', { name: 'Content #128', exact: true }).click()
  await expect(page.getByRole('dialog').getByText(fileKey)).toBeVisible()
  expect(requests.length).toBe(4)
  await page.keyboard.press('Escape')
  await page.getByRole('button', { name: 'Refresh', exact: true }).click()
  await page.clock.runFor(10_001)
  expect(requests.length).toBe(4)
  const row = await page.getByRole('row').nth(1).boundingBox()
  expect(row?.height).toBeLessThan(80)
})

test('keyboard subject popovers cancel each reader on focus exit or Escape', async ({ page, systemServer }) => {
  const requests: string[] = []
  const cancelled: string[] = []
  await page.route('**/api/v1/task-subjects/**', (route) => {
    requests.push(new URL(route.request().url()).pathname)
  })
  page.on('requestfailed', (request) => {
    if (request.url().includes('/task-subjects/')) cancelled.push(new URL(request.url()).pathname)
  })
  await openTasks(page, systemServer.adminURL, [task(201), task(200, 'running', '129')])
  const first = page.getByRole('button', { name: 'Content #128', exact: true })
  const second = page.getByRole('button', { name: 'Content #129', exact: true })
  const dialog = page.getByRole('dialog')
  const paths = ['128', '129', '129'].map((key) => `/api/v1/task-subjects/storage_content/${key}`)
  const open = async (trigger: Locator, count: number) => {
    await expect(trigger).toBeFocused()
    await page.keyboard.press('Enter')
    await expect(dialog).toHaveCount(1)
    await expect(dialog).toHaveAccessibleName(await trigger.innerText())
    await expect(dialog.getByText('Loading…')).toBeVisible()
    await expect.poll(() => requests).toEqual(paths.slice(0, count))
    expect(cancelled).toHaveLength(count - 1)
  }
  await first.focus()
  await open(first, 1)
  await page.keyboard.press('Tab')
  await expect(dialog).toHaveCount(0)
  await expect.poll(() => cancelled).toEqual(paths.slice(0, 1))
  await expect(first).not.toBeFocused()
  await page.keyboard.press('Tab')
  const details = page.getByRole('button', { name: 'Details for task 201' })
  await expect(details).toBeFocused()
  await page.keyboard.press('Tab')
  await open(second, 2)
  await page.keyboard.press('Shift+Tab')
  await expect(dialog).toHaveCount(0)
  await expect(details).toBeFocused()
  await expect.poll(() => cancelled).toEqual(paths.slice(0, 2))
  await page.keyboard.press('Tab')
  await open(second, 3)
  await page.keyboard.press('Escape')
  await expect(dialog).toHaveCount(0)
  await expect(second).toBeFocused()
  await expect.poll(() => cancelled).toEqual(paths)
  await expect(page.getByRole('tooltip')).toHaveCount(0)
  expect(requests).toEqual(paths)
})

test('moving focus inside a batch popover keeps its copy button available', async ({ page, systemServer }) => {
  const batch: TaskSubjectInfo = {
    subject_type: 'storage_commit_request',
    subject_key: 'request-1',
    bucket: 'files',
    content_count: 3,
  }
  await page.route('**/api/v1/task-subjects/storage_commit_request/request-1', (route) =>
    route.fulfill({ json: batch })
  )
  await openTasks(page, systemServer.adminURL, [
    {
      ...task(201, 'failed'),
      type: 'storage_commit',
      operation: 'Commit batch',
      subject_type: batch.subject_type,
      subject_key: batch.subject_key,
    },
  ])
  const trigger = page.getByRole('button', { name: 'Batch', exact: true })
  await trigger.focus()
  await expect(page.getByRole('tooltip').getByRole('note', { name: 'Batch ID: request-1' })).toBeVisible()
  await page.keyboard.press('Enter')
  const panel = page.getByRole('dialog', { name: 'Batch', exact: true })
  await expect(panel.getByRole('note', { name: 'Batch ID: request-1' })).toBeFocused()
  await page.keyboard.press('Tab')
  await expect(panel.getByRole('button', { name: 'Copy Batch ID' })).toBeFocused()
  await page.keyboard.press('Escape')
  await expect(panel).toHaveCount(0)
  await expect(trigger).toBeFocused()
  await expect(page.getByRole('tooltip')).toHaveCount(0)
})

test('an unfinished subject read survives overlay switching and cancels after its final viewer closes', async ({
  page,
  systemServer,
}) => {
  await page.clock.install()
  let requests = 0
  let aborted = 0
  await page.route('**/api/v1/task-subjects/**', () => {
    requests++
  })
  page.on('requestfailed', (request) => {
    if (request.url().includes('/task-subjects/')) aborted++
  })
  const state = () => ({ requests, aborted })
  await openTasks(
    page,
    systemServer.adminURL,
    pagedSubjects([
      task(205),
      task(204, 'running', '129'),
      task(203, 'running', '130'),
      task(202, 'running', '131'),
      task(201, 'running', '132'),
      task(200),
    ])
  )
  await pauseClock(page)
  const first = page.getByRole('button', { name: 'Content #128', exact: true }).first()
  const second = page.getByRole('button', { name: 'Content #128', exact: true }).nth(1)
  await first.hover()
  await page.clock.runFor(201)
  await page.clock.resume()
  await expect(page.getByRole('tooltip').getByText('Loading…', { exact: true })).toBeVisible()
  await first.click()
  await expect(page.getByRole('dialog').getByText('Loading…', { exact: true })).toBeVisible()
  expect(state()).toEqual({ requests: 1, aborted: 0 })
  await second.hover()
  await page.clock.runFor(201)
  await expect(page.getByRole('tooltip')).toHaveCount(1)
  await expect(page.getByRole('tooltip').getByText('Loading…', { exact: true })).toBeVisible()
  expect(state()).toEqual({ requests: 1, aborted: 0 })
  await page.mouse.move(0, 0)
  // A subsequent move leaves the hoverable tooltip's pointer grace area.
  await page.getByRole('heading', { name: 'Tasks', exact: true }).hover()
  await expect(page.getByRole('tooltip')).toHaveCount(0)
  expect(state()).toEqual({ requests: 1, aborted: 0 })
  await page.keyboard.press('Escape')
  await expect(page.getByRole('dialog')).toHaveCount(0)
  await expect.poll(state).toEqual({ requests: 1, aborted: 1 })
  await page.clock.runFor(201)
  expect(state()).toEqual({ requests: 1, aborted: 1 })
  await first.click()
  await expect.poll(state).toEqual({ requests: 2, aborted: 1 })
  await page.getByRole('button', { name: 'Next', exact: true }).click()
  await expect.poll(state).toEqual({ requests: 2, aborted: 2 })
  const pagedSubject = page.getByRole('button', { name: 'Content #128', exact: true })
  await expect(pagedSubject).toHaveCount(1)
  await pagedSubject.click()
  await expect.poll(state).toEqual({ requests: 3, aborted: 2 })
  await page.getByRole('link', { name: 'Wallet', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'Wallet', exact: true })).toBeVisible()
  await expect.poll(state).toEqual({ requests: 3, aborted: 3 })
})

test('touch opens the same subject information and acknowledgement preserves failure and duration', async ({
  browser,
  systemServer,
}) => {
  const context = await browser.newContext({ hasTouch: true, deviceScaleFactor: 2 })
  const page = await context.newPage()
  try {
    let requests = 0
    await page.route('**/api/v1/task-subjects/**', async (route) => {
      requests++
      await route.fulfill({ json: subject })
    })
    const row = task(201)
    await blockServerEvents(page)
    await openTasks(page, systemServer.adminURL, [row])
    await page.getByRole('button', { name: 'Content #128', exact: true }).tap()
    await expect(page.getByRole('dialog').getByText(fileKey)).toBeVisible()
    expect(requests).toBe(1)
    await page.keyboard.press('Escape')
    row.status = 'pending'
    row.presentation_status = 'waiting'
    row.wait_reason = 'storage_pending'
    row.finished_at = undefined
    await page.getByRole('button', { name: 'Refresh', exact: true }).tap()
    await expect(page.getByText('2m 13s', { exact: true })).toHaveCount(0)
    row.status = 'failed'
    row.presentation_status = 'failed'
    row.wait_reason = undefined
    row.max_attempts = null
    row.finished_at = '2026-10-03T01:04:00Z'
    row.acknowledgeable = true
    await page.getByRole('button', { name: 'Refresh', exact: true }).tap()
    await expect(page.getByText('Failed', { exact: true })).toBeVisible()
    await expect(page.getByText('1h 4m', { exact: true })).toBeVisible()
    let acknowledgements = 0
    await page.route('**/api/v1/tasks/201/acknowledge', (route) => {
      expect(route.request().method()).toBe('POST')
      acknowledgements++
      row.acknowledged_at = '2026-10-04T00:00:00Z'
      row.acknowledgeable = false
      return route.fulfill({ json: { status: 'acknowledged' } })
    })
    await page.getByRole('button', { name: 'Acknowledge', exact: true }).tap()
    await expect(page.getByText('1h 4m', { exact: true })).toHaveCount(0)
    await page.getByRole('tab', { name: 'Closed', exact: true }).click()
    await expect(page.getByText('Acknowledged', { exact: true })).toBeVisible()
    await expect(page.getByText('Failed', { exact: true })).toBeVisible()
    await expect(page.getByText('1h 4m', { exact: true })).toBeVisible()
    await expect(page.getByRole('button', { name: 'Acknowledge', exact: true })).toHaveCount(0)
    expect(acknowledgements).toBe(1)
    expect(requests).toBe(1)
  } finally {
    await context.close()
  }
})

test('bulk acknowledgement keeps the original type and server cutoff while new failures arrive', async ({
  page,
  systemServer,
}) => {
  await blockServerEvents(page)
  await page.clock.install()
  const cutoff = '2026-10-03T00:02:13.123456789Z'
  const first = upload(201, 'failed')
  const next = { ...first, id: 202, finished_at: '2026-10-03T00:02:14Z' }
  const rows = [first]
  let acknowledged = false
  await mockTaskList(page, rows)
  await page.route('**/api/v1/tasks/acknowledge/preview?*', (route) => {
    expect(route.request().method()).toBe('GET')
    expect(new URL(route.request().url()).searchParams.get('type')).toBe(first.type)
    return route.fulfill({ json: { count: rows.length, as_of: cutoff } })
  })
  await page.route('**/api/v1/tasks/acknowledge', (route) => {
    expect(route.request().method()).toBe('POST')
    expect(route.request().postDataJSON()).toEqual({ type: first.type, failed_before: cutoff })
    rows.shift()
    acknowledged = true
    return route.fulfill({ json: { acknowledged: 1 } })
  })
  await signIn(page, new URL('/tasks?status=failed&type=storage_store', systemServer.adminURL).href, 'Tasks')
  await page.getByRole('button', { name: 'Acknowledge all' }).click()
  const review = page.getByRole('alertdialog', { name: 'Acknowledge failed tasks' })
  await expect(review).toBeVisible()
  rows.push(next)
  const refresh = page.waitForResponse('**/api/v1/tasks?*')
  await page.clock.fastForward(10_001)
  await refresh
  await review.getByRole('button', { name: 'Acknowledge 1 task', exact: true }).click()
  await expect(review).toBeHidden()
  expect(acknowledged).toBe(true)
  await expect(page.getByRole('button', { name: 'Details for task 202' })).toBeVisible()
  await expect(page.getByRole('button', { name: 'Details for task 201' })).toHaveCount(0)
})

test('opening a cached task from history never focuses or triggers Retry', async ({ page, systemServer }) => {
  const latest: TaskItem = {
    ...upload(301, 'failed'),
    retry_of_task_id: 300,
    retryable: true,
    retry_task_id: 301,
  }
  const previous = { ...upload(300, 'failed'), superseded_at: '2026-10-03T00:03:00Z' }
  let retries = 0
  await page.route('**/api/v1/tasks/301/retry', (route) => {
    retries++
    return route.abort()
  })
  const rounds = [latest, previous]
  for (const item of rounds) await mockTaskDetails(page, item, { history: rounds })
  await openTasks(page, systemServer.adminURL, [latest])
  await page.getByRole('button', { name: 'Details for task 301' }).click()
  const details = page.getByRole('dialog')
  await expect(details).toHaveAccessibleDescription('Task 301')
  const history = details.getByRole('tab', { name: 'History', exact: true })
  for (const id of [300, 301]) {
    await history.click()
    await details.getByRole('button', { name: `Task ${id}`, exact: true }).press('Enter')
    await expect(details).toHaveAccessibleDescription(`Task ${id}`)
    await expect(details.getByRole('heading', { name: 'Upload data', exact: true })).toBeFocused()
  }
  await expect(details.getByRole('button', { name: 'Retry', exact: true })).toBeVisible()
  await page.keyboard.press('Enter')
  await expect(details).toHaveAccessibleDescription('Task 301')
  expect(retries).toBe(0)
})
