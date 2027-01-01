import type { Route } from '@playwright/test'
import type { AuthSession, FilecoinReadinessData } from '../src/api/client'
import { expect, signIn, test } from './fixtures'

test('unknown protected paths return API errors and authenticated deep links reload', async ({
  page,
  systemServer,
}) => {
  const missing = new URL('/api/v1/__missing__', systemServer.adminURL).href
  const unauthenticated = await page.request.get(missing)
  expect(unauthenticated.status()).toBe(401)
  expect(unauthenticated.headers()['content-type']).not.toContain('text/html')
  await signIn(page, systemServer.adminURL)
  const authenticated = await page.request.get(missing)
  expect(authenticated.status()).toBe(404)
  expect(authenticated.headers()['content-type']).not.toContain('text/html')

  await page.goto(new URL('/tasks?scope=history', systemServer.adminURL).href)
  const closed = page.getByRole('tab', { name: 'Closed', exact: true })
  await expect(closed).toHaveAttribute('aria-selected', 'true')
  await page.reload()
  await expect(closed).toHaveAttribute('aria-selected', 'true')
})

test('admin session renewal follows trusted activity and sign-out cancels an in-flight request', async ({
  page,
  systemServer,
}) => {
  await page.clock.setFixedTime(Date.now())
  const login = page.waitForResponse('**/api/v1/auth/login')
  await signIn(page, systemServer.adminURL)
  const session: AuthSession = await (await login).json()
  const refreshAt = Date.parse(session.refresh_after)
  const endpoint = '**/api/v1/auth/refresh'
  let requests = 0
  await page.route(endpoint, async (route) => {
    requests++
    if (requests === 1) {
      const response = await route.fetch()
      expect(response.status()).toBe(200)
      const next = await response.json()
      await route.fulfill({ response, json: { ...next, refresh_after: new Date(refreshAt + 60_000).toISOString() } })
    }
  })

  await page.clock.setFixedTime(refreshAt - 1)
  await page.keyboard.press('Tab')
  await page.clock.setFixedTime(refreshAt)
  await page.evaluate(() => {
    document.dispatchEvent(new Event('visibilitychange'))
    document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Tab' }))
  })
  expect(requests).toBe(0)
  const completed = page.waitForResponse(endpoint)
  await page.keyboard.press('Tab')
  await (await completed).finished()
  await page.keyboard.press('Tab')
  expect(requests).toBe(1)

  await page.clock.setFixedTime(refreshAt + 61_000)
  await page.keyboard.press('Tab')
  await expect.poll(() => requests).toBe(2)
  await page.keyboard.press('Tab')
  const aborted = page.waitForEvent('requestfailed', (request) => request.url().endsWith('/api/v1/auth/refresh'))
  await page.getByRole('button', { name: 'Sign out' }).click()
  await expect(page.getByRole('heading', { name: 'SynapS3 Admin' })).toBeVisible()
  await aborted
  expect(requests).toBe(2)
})

test('only a ready runtime exposes all routes and subscribes once to admin events', async ({ page, systemServer }) => {
  let mode: 'setup' | 'ready' = 'setup'
  let available = false
  let streams = 0
  await page.route('**/api/v1/events', (route) => {
    streams++
    return route.fulfill({ status: 204 })
  })
  await page.route('**/api/v1/settings', async (route) => {
    const response = await route.fetch()
    const data = await response.json()
    await route.fulfill({ response, json: { ...data, mode, runtime_available: available } })
  })
  await signIn(page, new URL('/settings', systemServer.adminURL).href, 'Settings')
  const wallet = page.getByRole('link', { name: 'Wallet', exact: true })
  await expect(page.getByText(/Setup mode is active/)).toBeVisible()
  await expect(wallet).toHaveCount(0)
  expect(streams).toBe(0)

  mode = 'ready'
  await page.reload()
  await expect(page.getByText(/Restart SynapS3 to enable the full dashboard/)).toBeVisible()
  await expect(wallet).toHaveCount(0)
  await page.goto(new URL('/wallet', systemServer.adminURL).href)
  await expect(page.getByText('Setup required', { exact: true })).toBeVisible()
  await expect(wallet).toHaveCount(0)
  expect(streams).toBe(0)

  available = true
  await page.reload()
  await expect(wallet).toBeVisible()
  await expect(page.getByRole('heading', { name: 'Wallet', exact: true })).toBeVisible()
  await expect.poll(() => streams).toBe(1)
  await page.getByRole('link', { name: 'Settings', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'Settings', exact: true })).toBeVisible()
  expect(streams).toBe(1)
})

for (const failure of [200, 401, 503, 'network'] as const) {
  test(`failed sign-out (${failure}) preserves the session, CSRF and renewal`, async ({ page, systemServer }) => {
    await page.clock.setFixedTime(Date.now())
    const login = page.waitForResponse('**/api/v1/auth/login')
    await signIn(page, systemServer.adminURL)
    const session: AuthSession = await (await login).json()
    await page.route(
      '**/api/v1/auth/logout',
      (route) => (failure === 'network' ? route.abort() : route.fulfill({ status: failure, json: {} })),
      { times: 1 }
    )
    await page.getByRole('button', { name: 'Sign out' }).click()
    const notice = page.getByRole('alert').filter({ hasText: 'Could not sign out' })
    await expect(notice).toBeVisible()
    await expect(page.getByRole('heading', { name: 'Overview', exact: true })).toBeVisible()
    await page.clock.setFixedTime(Date.parse(session.refresh_after) + 1)
    const refresh = page.waitForResponse('**/api/v1/auth/refresh')
    await page.keyboard.press('Tab')
    const response = await refresh
    expect(response.status()).toBe(200)
    const csrf = await response.request().headerValue('X-SynapS3-CSRF')
    expect(csrf === session.csrf_token, 'Renewal should keep the CSRF token after failed sign-out').toBe(true)
    const logout = page.waitForResponse('**/api/v1/auth/logout')
    await notice.getByRole('button', { name: 'Retry' }).click()
    expect((await logout).status()).toBe(204)
    await expect(page.getByRole('heading', { name: 'SynapS3 Admin' })).toBeVisible()
  })
}

for (const first of ['readiness', 'sign-out'] as const) {
  test(`active reads survive failed sign-out when ${first} finishes first`, async ({ page, systemServer }) => {
    const readiness = Promise.withResolvers<Route>()
    const logout = Promise.withResolvers<Route>()
    let reads = 0
    await page.route('**/api/v1/filecoin/readiness', (route) => {
      reads++
      readiness.resolve(route)
    })
    await page.route('**/api/v1/auth/logout', (route) => logout.resolve(route))
    await signIn(page, systemServer.adminURL)
    const read = await readiness.promise
    await page.getByRole('button', { name: 'Sign out' }).click()
    const exit = await logout.promise
    const message = 'The configured network is unavailable.'
    const showReadiness = async () => {
      const json: FilecoinReadinessData = {
        mode: 'runtime',
        checked_at: new Date().toISOString(),
        status: 'blocked',
        checks: [{ id: 'network_match', status: 'blocked', message }],
      }
      const response = page.waitForResponse(read.request().url())
      await read.fulfill({ json })
      await (await response).finished()
    }
    if (first === 'readiness') await showReadiness()
    await exit.fulfill({ status: 503, json: {} })
    await expect(page.getByText('Could not sign out.')).toBeVisible()
    if (first === 'sign-out') await showReadiness()
    await expect(page.getByRole('heading', { name: 'Overview', exact: true })).toBeVisible()
    await expect(page.getByText(message, { exact: true })).toBeVisible()
    expect(reads).toBe(1)
  })
}

test('successful sign-out cancels an active read without retrying it', async ({ page, systemServer }) => {
  await page.clock.install()
  let reads = 0
  await page.route('**/api/v1/filecoin/readiness', () => {
    reads++
  })
  await signIn(page, systemServer.adminURL)
  await expect.poll(() => reads).toBe(1)
  const aborted = page.waitForEvent('requestfailed', (request) => request.url().endsWith('/api/v1/filecoin/readiness'))
  await page.getByRole('button', { name: 'Sign out' }).click()
  await expect(page.getByLabel('Password')).toBeVisible()
  await aborted
  await page.clock.fastForward(60_000)
  expect(reads).toBe(1)
})

for (const timing of ['immediate', 'while dismissing', 'after ten minutes', 'response after new login'] as const) {
  test(`a new session never displays previous batch notifications (${timing})`, async ({ page, systemServer }) => {
    await page.clock.install()
    await page.route('**/api/v1/events', (route) => route.fulfill({ status: 204 }))
    const batch = {
      request_id: 'previous-session',
      bucket_name: 'test',
      provider_id: '123',
      status: 'collecting',
      member_count: 1,
      total_bytes: 1,
      can_seal: true,
    }
    const seal = Promise.withResolvers<Route>()
    let batches = [batch]
    let reads = 0
    await page.route('**/api/v1/commit-batches?*', (route) => {
      reads++
      return route.fulfill({ json: { batches } })
    })
    await page.route('**/api/v1/commit-batches/*/seal', (route) => seal.resolve(route))
    await signIn(page, new URL('/commit-batches', systemServer.adminURL).href, 'Batches')
    if (timing === 'while dismissing') await page.clock.pauseAt(await page.evaluate(() => Date.now() + 1000))
    await page.getByRole('button', { name: 'Submit next batch', exact: true }).click()
    const request = await seal.promise
    batches = []
    if (timing !== 'response after new login') {
      await request.fulfill({ json: batch })
      await expect(page.getByText('Batch submission requested')).toBeVisible()
      await expect(page.getByText('Batch ' + batch.request_id)).toBeVisible()
      if (timing === 'while dismissing') {
        await page.clock.fastForward(4001)
        await expect(page.locator('[data-sonner-toast]')).toHaveAttribute('data-removed', 'true')
      }
    }
    await page.getByRole('button', { name: 'Sign out' }).click()
    await expect(page.getByLabel('Password')).toBeVisible()
    await expect(page.getByText('Batch ' + batch.request_id)).toBeHidden()
    if (timing === 'after ten minutes') await page.clock.fastForward(600_000)
    await page.getByLabel('Password').fill('system-test-admin-password')
    await page.getByRole('button', { name: 'Sign in' }).click()
    await expect(page.getByText('No batches in this view')).toBeVisible()
    const previous = page.getByText(/Batch submission requested|Could not submit the batch|previous-session/)
    if (timing === 'while dismissing') {
      expect(await page.locator('body').ariaSnapshot()).not.toContain(batch.request_id)
      await expect(previous.first()).toBeHidden()
    } else {
      expect(await previous.allTextContents()).toEqual([])
    }
    const before = reads
    if (timing === 'response after new login') {
      const response = page.waitForResponse(request.request().url())
      await request.fulfill({ json: batch })
      await (await response).finished()
    }
    await page.clock.fastForward(500)
    expect(await previous.allTextContents()).toEqual([])
    expect(reads).toBe(before)
  })
}
