import type { Page } from '@playwright/test'
import type { TaskEvents, TaskItem, TaskListResponse, TaskPolicy } from '../src/api/client'

export async function mockTaskList(page: Page, rows: TaskItem[]) {
  const requests: URLSearchParams[] = []
  await page.route('**/api/v1/tasks?*', (route) => {
    const params = new URL(route.request().url()).searchParams
    requests.push(params)
    const scope = params.get('scope') || 'work'
    const status = params.get('status')
    const type = params.get('type')
    const cursor = Number(params.get('cursor'))
    const limit = Number(params.get('limit') || 50)
    const matching = rows
      .filter((row) => {
        const open = ['pending', 'running', 'failed'].includes(row.status) && !row.acknowledged_at && !row.superseded_at
        return (
          scope === (open ? 'work' : 'history') &&
          (!status || row.status === status) &&
          (!type || row.type === type) &&
          (!cursor || row.id < cursor)
        )
      })
      .sort((a, b) => b.id - a.id)
    const tasks = matching.slice(0, limit)
    const json: TaskListResponse = { tasks }
    if (matching.length > limit) json.next_cursor = tasks.at(-1)?.id
    return route.fulfill({ json })
  })
  return requests
}

export async function mockTaskDetails(
  page: Page,
  task: TaskItem,
  {
    history = [task],
    events = { events: [] },
    policy = null,
  }: {
    history?: TaskItem[]
    events?: TaskEvents
    policy?: TaskPolicy | null
  } = {}
) {
  const path = `**/api/v1/tasks/${task.id}`
  await page.route(path, (route) => route.fulfill({ json: { task, policy } }))
  await page.route(`${path}/history*`, (route) => route.fulfill({ json: { tasks: history } }))
  await page.route(`${path}/events*`, (route) => route.fulfill({ json: events }))
}

export function retryTask(source: TaskItem, id: number, maxAttempts: number): TaskItem {
  const now = new Date().toISOString()
  source.retryable = false
  source.retry_task_id = null
  source.updated_at = now
  source.superseded_at = now
  return {
    id,
    type: source.type,
    operation: source.operation,
    subject_type: source.subject_type,
    subject_key: source.subject_key,
    status: 'pending',
    presentation_status: 'queued',
    retryable: false,
    retry_task_id: null,
    retry_of_task_id: source.id,
    acknowledgeable: false,
    retry_count: 0,
    max_attempts: maxAttempts,
    available_at: now,
    created_at: now,
    updated_at: now,
  }
}

export function defaultPolicy(maxAttempts: number): TaskPolicy {
  return {
    max_attempts: maxAttempts,
    initial_delay: '10s',
    maximum_delay: '5m0s',
    multiplier: 2,
    jitter: 0.2,
    invocation_timeout: '0s',
    observation_window: '0s',
  }
}
