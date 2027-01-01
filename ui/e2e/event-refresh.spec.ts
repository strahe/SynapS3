import type { Route } from '@playwright/test'
import type { TaskItem } from '../src/api/client'
import { expect, holdAdminEvent, signIn, test } from './fixtures'

test('readiness refresh stays disabled until the active check finishes', async ({ page, systemServer }) => {
  const held = Promise.withResolvers<Route>()
  let reads = 0
  const json = {
    mode: 'runtime',
    checked_at: new Date().toISOString(),
    status: 'blocked',
    checks: [{ id: 'wallet_fil_gas', status: 'blocked', message: 'FIL balance is empty.' }],
  }
  await page.route('**/api/v1/filecoin/readiness', (route) => {
    if (++reads === 2) return held.resolve(route)
    if (reads === 3) return route.fulfill({ status: 503 })
    return route.fulfill({ json })
  })
  await signIn(page, new URL('/wallet', systemServer.adminURL).href, 'Wallet')
  await expect(page.getByLabel('Fund USDFC')).toBeVisible()
  const banner = page.getByRole('alert').filter({ hasText: /FIL balance is empty|readiness could not be checked/ })
  const refresh = banner.getByRole('button', { name: 'Refresh' })
  await refresh.click()
  const request = await held.promise
  await expect(refresh).toBeDisabled()
  await refresh.click({ force: true })
  const wallet = page.waitForResponse('**/api/v1/wallet')
  await page.getByRole('button', { name: 'Refresh', exact: true }).last().click()
  await (await wallet).finished()
  expect(reads).toBe(2)
  await request.fulfill({ status: 503 })
  await expect(banner).toContainText('Filecoin readiness could not be checked')
  await expect(refresh).toBeEnabled()
  await refresh.click()
  await expect(banner).toContainText('FIL balance is empty.')
  await expect(refresh).toBeEnabled()
  expect(reads).toBe(4)
})

test('an event arriving during the first history read triggers a fresh snapshot', async ({ page, systemServer }) => {
  const sendEvent = await holdAdminEvent(page)
  const held = Promise.withResolvers<Route>()
  const timestamp = new Date().toISOString()
  const task: TaskItem = {
    id: 303,
    type: 'storage_store',
    operation: 'Upload data',
    status: 'completed',
    presentation_status: 'completed',
    subject_type: 'storage_copy',
    subject_key: '101',
    retry_count: 0,
    max_attempts: null,
    retry_of_task_id: null,
    retry_task_id: null,
    retryable: false,
    acknowledgeable: false,
    created_at: timestamp,
    updated_at: timestamp,
    available_at: timestamp,
    finished_at: timestamp,
  }
  let reads = 0
  await page.route('**/api/v1/tasks?*', (route) => {
    const scope = new URL(route.request().url()).searchParams.get('scope')
    expect(scope).toBe('history')
    if (++reads === 1) return held.resolve(route)
    return route.fulfill({ json: { tasks: [task] } })
  })
  await signIn(page, new URL('/tasks?scope=history', systemServer.adminURL).href, 'Tasks')
  const first = await held.promise
  await sendEvent({
    topic: 'upload_state_changed',
    task_id: task.id,
    task_type: task.type,
    status: task.status,
    subject_type: task.subject_type,
    subject_key: task.subject_key,
  })
  await first.fulfill({ json: { tasks: [] } })
  await expect(page.getByRole('row').filter({ hasText: '303' })).toContainText('Completed')
  expect(reads).toBe(2)
})
