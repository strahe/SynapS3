import type { Page, Route } from '@playwright/test'
import type { BucketDetail, ObjectListResponse } from '../src/api/client'
import { createOwnedBucket, expect, signIn, test } from './fixtures'

const source = 'original-upload-bucket'
const endpoint = `**/api/v1/buckets/${source}`
const files = ['first', 'second', 'third']

test.use({ screenshot: 'off', trace: 'off', video: 'off' })

function uploadNotice(page: Page, key: string) {
  return page.locator('[data-sonner-toast]').filter({ hasText: source + '/' + key })
}

async function startBatch(page: Page, second: 413 | 503 | 'drop' | 'continue' = 503, batch = files) {
  const first = Promise.withResolvers<Route>()
  const sent: string[] = []
  await page.route('**/api/v1/buckets/*/objects/upload?*', async (route) => {
    const url = new URL(route.request().url())
    sent.push(url.pathname.split('/')[4] + '/' + url.searchParams.get('key'))
    if (sent.length === 1) return first.resolve(route)
    if (sent.length === 2 && second !== 'continue') {
      if (second !== 'drop') return route.fulfill({ status: second, json: {} })
      expect((await route.fetch()).ok()).toBe(true)
      return route.abort('connectionreset')
    }
    return route.continue()
  })
  await page.getByRole('button', { name: 'Upload files', exact: true }).first().click()
  const upload = page.getByRole('dialog', { name: 'Upload files' })
  const selected = batch.length === 1 ? batch : [...batch, 'duplicate', 'duplicate', 'oversized']
  await upload.getByLabel('Files').setInputFiles(
    selected.map((name) => ({
      name,
      mimeType: 'text/plain',
      buffer: Buffer.alloc(name === 'oversized' ? 2 : 0),
    }))
  )
  await expect(upload.getByText('Failed', { exact: true })).toHaveCount(selected.length - batch.length)
  await upload.getByRole('button', { name: 'Upload', exact: true }).click()
  return { first: await first.promise, sent }
}

test.beforeEach(async ({ page }) => {
  await page.clock.setFixedTime(Date.now())
  await page.route('**/api/v1/events', (route) => route.fulfill({ status: 204 }))
  await page.route(
    endpoint,
    async (route) => {
      let bucket!: BucketDetail
      await expect
        .poll(async () => {
          bucket = await (await route.fetch()).json()
          return bucket.status
        })
        .toBe('ready')
      await route.fulfill({ json: { ...bucket, max_object_size: 1 } })
    },
    { times: 1 }
  )
})

test('a submitted batch finishes on its original prefix after Back and switching buckets', async ({
  page,
  systemServer,
}) => {
  await page.route(`${endpoint}/objects?*`, (route) => {
    if (new URL(route.request().url()).searchParams.has('prefix')) return route.continue()
    const folder = { name: 'archive/', prefix: 'archive/' }
    return route.fulfill({ json: { objects: [], folders: [folder], has_more: false } })
  })
  await createOwnedBucket(page, systemServer.adminURL, source)
  const folder = page.getByRole('button', { name: 'archive/', exact: true })
  await folder.click()
  await expect(page.getByText('This folder is empty')).toBeVisible()
  const { first, sent } = await startBatch(page, 413)
  await page.goBack()
  await page.goBack()
  await page.getByRole('button', { name: 'Create bucket' }).first().click()
  const create = page.getByRole('dialog', { name: 'Create bucket' })
  await create.getByLabel('Bucket name').fill('other-bucket')
  await create.getByLabel('Owner').click()
  await page.getByRole('option', { name: 'SYSTEMTESTOWNER (User+)' }).click()
  await create.getByRole('button', { name: 'Create', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'other-bucket' })).toBeVisible()
  await first.continue()
  await expect.poll(() => sent).toEqual(files.map((file) => source + '/archive/' + file))
  const failure = uploadNotice(page, 'archive/second')
  await expect(failure).toBeVisible()
  await expect(failure).toContainText('File too large. Choose a smaller file.')
  await expect(failure).not.toContainText(/413|new version/)
  await expect(page.getByText('No objects yet')).toBeVisible()
  await expect(page).toHaveURL(/\/buckets\/other-bucket$/)
  await page.goBack()
  await page.getByRole('link', { name: source, exact: true }).click()
  await folder.click()
  await expect(page.getByRole('button', { name: 'Actions for archive/first' })).toBeVisible()
  await expect(page.getByRole('button', { name: 'Actions for archive/third' })).toBeVisible()
  await expect(page.getByText('2 objects', { exact: true })).toBeVisible()
  expect(sent).toHaveLength(3)
})

for (const batch of [['first'], files]) {
  const lost = batch.length === 1 ? 'first' : 'second'
  test(`a detached batch reports a lost response for the ${lost} file and refreshes the bucket list`, async ({
    page,
    systemServer,
  }) => {
    await createOwnedBucket(page, systemServer.adminURL, source)
    const { first, sent } = await startBatch(page, 'drop', batch)
    await page.goBack()
    const row = page.getByRole('row').filter({ has: page.getByRole('link', { name: source, exact: true }) })
    await expect(row.getByRole('cell', { name: '0', exact: true })).toBeVisible()
    if (lost === 'first') {
      expect((await first.fetch()).ok()).toBe(true)
      await first.abort('connectionreset')
    } else {
      const last = page.waitForResponse(`${endpoint}/objects/upload?key=third`)
      await first.continue()
      expect((await last).ok()).toBe(true)
    }
    const stored = await page.request.get(new URL(`/api/v1/buckets/${source}/objects`, systemServer.adminURL).href)
    expect(stored.ok()).toBe(true)
    const data: ObjectListResponse = await stored.json()
    expect(data.objects.map((item) => item.key)).toEqual(batch)
    await expect(row.getByRole('cell', { name: String(batch.length), exact: true })).toBeVisible({ timeout: 5000 })
    const warning = uploadNotice(page, lost)
    await expect(warning).toBeVisible()
    await expect(warning).toContainText('Could not confirm upload')
    await expect(warning).toContainText(/check the version history.*may create a new version/i)
    await expect(page).toHaveURL(/\/buckets$/)
    expect(sent).toEqual(batch.map((file) => source + '/' + file))
    await page.getByRole('button', { name: 'Sign out' }).click()
    await page.getByLabel('Password').fill('system-test-admin-password')
    await page.getByRole('button', { name: 'Sign in' }).click()
    await expect(page.getByRole('link', { name: source, exact: true })).toBeVisible()
    await expect(warning).toHaveCount(0)
  })
}

test('a cold list read cannot hide a batch that finishes after returning to the bucket', async ({
  page,
  systemServer,
}) => {
  let reads = 0
  const reentry = Promise.withResolvers<Route>()
  await page.route(endpoint + '/objects?*', (route) => {
    if (++reads === 1) return
    if (reads === 2) return reentry.resolve(route)
    return route.continue()
  })
  await createOwnedBucket(page, systemServer.adminURL, source)
  await expect.poll(() => reads).toBe(1)
  const { first, sent } = await startBatch(page)
  await page.goBack()
  await expect(page.getByRole('heading', { name: 'Buckets', exact: true })).toBeVisible()
  await page.goForward()
  const waiting = await reentry.promise
  const response = await waiting.fetch()
  expect((await response.json()).objects).toHaveLength(0)
  await first.continue()
  await expect(page.getByText('2 objects', { exact: true })).toBeVisible()
  await waiting.fulfill({ response })
  await expect(page.getByRole('button', { name: 'Actions for third' })).toBeVisible()
  expect(sent).toEqual(files.map((file) => source + '/' + file))
})

async function signOutElsewhere(page: Page, adminURL: string) {
  const other = await page.context().newPage()
  await other.goto(adminURL)
  await other.getByRole('button', { name: 'Sign out' }).click()
  await expect(other.getByLabel('Password')).toBeVisible()
  return other
}

async function holdSignOut(page: Page) {
  const logout = Promise.withResolvers<Route>()
  await page.route('**/api/v1/auth/logout', (route) => logout.resolve(route))
  await page.getByRole('button', { name: 'Sign out' }).click()
  return logout.promise
}

async function reconnect(page: Page) {
  const verification = page.waitForResponse('**/api/v1/auth/session')
  await page.evaluate(() => window.dispatchEvent(new Event('offline')))
  await page.evaluate(() => window.dispatchEvent(new Event('online')))
  const verified = await verification
  expect(verified.ok()).toBe(true)
  await verified.finished()
}

async function holdRenewal(page: Page) {
  const pending = Promise.withResolvers<Route>()
  await page.route('**/api/v1/auth/refresh', (route) => pending.resolve(route), { times: 1 })
  await page.clock.setFixedTime(Date.now() + 301_000)
  await page.keyboard.press('Tab')
  const route = await pending.promise
  const response = await route.fetch()
  expect(response.ok()).toBe(true)
  return async () => {
    await route.fulfill({ response })
    expect((await route.request().response()) === null).toBe(true)
  }
}

async function renewSession(page: Page) {
  const refresh = page.waitForResponse('**/api/v1/auth/refresh')
  await page.keyboard.press('Tab')
  expect((await refresh).ok()).toBe(true)
}

for (const outcome of [
  'success',
  'failure',
  'window closed',
  'window closed after sign-out',
  'overlapping failures',
  'interrupted verification',
  'retry',
  'renewal',
  'reconnect',
] as const) {
  test(`a detached batch waits for another window to finish signing out (${outcome})`, async ({
    page,
    systemServer,
  }) => {
    await createOwnedBucket(page, systemServer.adminURL, source)
    const { first, sent } = await startBatch(page, 'continue')
    const saved = await first.fetch()
    expect(saved.ok()).toBe(true)
    await page.goBack()
    await expect(page.getByRole('heading', { name: 'Buckets', exact: true })).toBeVisible()
    const other = await page.context().newPage()
    await other.goto(systemServer.adminURL)
    const deliverRenewal =
      outcome === 'window closed after sign-out' || outcome === 'renewal' ? await holdRenewal(page) : undefined
    const exit = await holdSignOut(other)
    const local = outcome === 'overlapping failures' ? await holdSignOut(page) : undefined
    const completed = page.waitForResponse(first.request().url())
    await first.fulfill({ response: saved })
    await (await completed).finished()
    if (local) {
      await local.fulfill({ status: 503, json: {} })
      await expect(page.getByText('Could not sign out.')).toBeVisible()
    }
    await page.getByRole('link', { name: source, exact: true }).click()
    await expect(page.getByRole('heading', { name: source, exact: true })).toBeVisible()
    async function storedKeys() {
      const stored = await page.request.get(new URL(`/api/v1/buckets/${source}/objects`, systemServer.adminURL).href)
      expect(stored.ok()).toBe(true)
      const data: ObjectListResponse = await stored.json()
      return data.objects.map((item) => item.key)
    }
    expect(await storedKeys()).toEqual(['first'])
    expect(sent).toEqual([source + '/first'])
    const signedOut = outcome === 'success' || outcome === 'window closed after sign-out'
    if (outcome === 'success') {
      await exit.continue()
    } else if (outcome === 'window closed' || outcome === 'window closed after sign-out') {
      if (signedOut) expect((await exit.fetch()).status()).toBe(204)
      const held = Promise.withResolvers<Route>()
      await page.route('**/api/v1/auth/session', (route) => held.resolve(route), { times: 1 })
      await other.goto('about:blank')
      await exit.abort()
      await other.close()
      const verification = await held.promise
      await deliverRenewal?.()
      expect(sent).toEqual([source + '/first'])
      await verification.continue()
      expect((await verification.request().response())?.status()).toBe(signedOut ? 401 : 200)
    } else if (outcome === 'interrupted verification') {
      const held = Promise.withResolvers<Route>()
      await page.route('**/api/v1/auth/session', (route) => held.resolve(route), { times: 1 })
      await exit.fulfill({ status: 503, json: {} })
      const check = await held.promise
      const second = await holdSignOut(page)
      const resumed = page.waitForResponse('**/api/v1/auth/session', { timeout: 10_000 })
      await second.fulfill({ status: 503, json: {} })
      await expect(page.getByText('Could not sign out.')).toBeVisible()
      await check.continue()
      expect((await resumed).ok()).toBe(true)
    } else {
      const verificationFails = outcome === 'retry' || outcome === 'renewal' || outcome === 'reconnect'
      if (verificationFails) {
        await page.route('**/api/v1/auth/session', (route) => route.fulfill({ status: 503, json: {} }), { times: 1 })
      }
      await exit.fulfill({ status: 503, json: {} })
      await expect(other.getByText('Could not sign out.')).toBeVisible()
      if (verificationFails) {
        const notice = page.getByRole('alert').filter({ hasText: 'Could not verify your session.' })
        await expect(notice).toBeVisible()
        expect(sent).toEqual([source + '/first'])
        if (outcome === 'renewal') {
          await deliverRenewal?.()
          await renewSession(page)
        } else if (outcome === 'reconnect') {
          await page.clock.setFixedTime(Date.now() + 301_000)
          await reconnect(page)
        } else await notice.getByRole('button', { name: 'Retry' }).click()
        await expect(notice).toBeHidden()
      }
    }
    if (signedOut) {
      await expect(page.getByLabel('Password')).toBeVisible()
      await signIn(other.isClosed() ? await page.context().newPage() : other, systemServer.adminURL)
    }
    const expected = signedOut ? ['first'] : files
    await expect(page.getByRole('button', { name: 'Actions for ' + expected.at(-1) })).toBeVisible()
    expect(await storedKeys()).toEqual(expected)
    expect(sent).toEqual(expected.map((key) => source + '/' + key))
  })
}

test('a new login in another window stops a detached batch while both pages remain online', async ({
  page,
  systemServer,
}) => {
  await createOwnedBucket(page, systemServer.adminURL, source)
  const { first, sent } = await startBatch(page, 'continue')
  const saved = await first.fetch()
  expect(saved.ok()).toBe(true)
  await page.goBack()
  await expect(page.getByRole('heading', { name: 'Buckets', exact: true })).toBeVisible()
  let verifications = 0
  page.on('request', (request) => {
    if (new URL(request.url()).pathname === '/api/v1/auth/session') verifications++
  })
  const other = await signOutElsewhere(page, systemServer.adminURL)
  await expect(page.getByLabel('Password')).toBeVisible()
  await signIn(other, systemServer.adminURL)
  await other.close()
  const completed = page.waitForResponse(first.request().url())
  await first.fulfill({ response: saved })
  await (await completed).finished()
  await page.getByRole('link', { name: source, exact: true }).click()
  await expect(page.getByRole('button', { name: 'Actions for first' })).toBeVisible()
  expect(sent).toEqual([source + '/first'])
  expect(verifications).toBe(1)
  await expect(uploadNotice(page, 'first')).toHaveCount(0)
})

for (const outcome of ['unchanged', 'replaced', 'replaced during sign-out'] as const) {
  test(`session verification keeps uploads and drafts only for the same login (${outcome})`, async ({
    page,
    systemServer,
  }) => {
    if (outcome !== 'unchanged') {
      await page.addInitScript(() => {
        Object.defineProperty(window, 'BroadcastChannel', { value: undefined })
      })
    }
    await createOwnedBucket(page, systemServer.adminURL, source)
    const { first, sent } = await startBatch(page)
    const saved = await first.fetch()
    expect(saved.ok()).toBe(true)
    await page.goBack()
    await expect(page.getByRole('heading', { name: 'Buckets', exact: true })).toBeVisible()
    const exit = outcome === 'replaced during sign-out' ? await holdSignOut(page) : undefined
    await page.getByRole('button', { name: 'Create bucket' }).first().click()
    const draft = page.getByRole('dialog', { name: 'Create bucket' })
    await draft.getByLabel('Bucket name').fill('unsaved-bucket')
    if (outcome !== 'unchanged') {
      const other = await signOutElsewhere(page, systemServer.adminURL)
      await signIn(other, systemServer.adminURL)
      await other.close()
    }
    await page.clock.setFixedTime(Date.now() + 301_000)
    await reconnect(page)
    if (outcome === 'unchanged') await renewSession(page)
    if (exit) {
      const done = page.waitForResponse(exit.request().url())
      await exit.fulfill({ status: 503, json: {} })
      await (await done).finished()
    }
    const completed = page.waitForResponse(first.request().url())
    await first.fulfill({ response: saved })
    await (await completed).finished()
    if (outcome === 'unchanged') {
      await expect(draft.getByLabel('Bucket name')).toHaveValue('unsaved-bucket')
      await page.keyboard.press('Escape')
    }
    await expect(draft).toBeHidden()
    await page.getByRole('link', { name: source, exact: true }).click()
    await expect(page.getByRole('button', { name: 'Actions for first' })).toBeVisible()
    if (outcome === 'unchanged') await expect(page.getByRole('button', { name: 'Actions for third' })).toBeVisible()
    expect(sent).toEqual((outcome === 'unchanged' ? files : ['first']).map((file) => source + '/' + file))
    await expect(uploadNotice(page, 'first')).toHaveCount(0)
    await expect(page.getByText('Could not sign out.')).toHaveCount(0)
  })
}

for (const outcome of ['sign out', 'sign-out failure', 'session expiration', 'late response'] as const) {
  test(`a detached upload queue only resumes in the original session (${outcome})`, async ({ page, systemServer }) => {
    await createOwnedBucket(page, systemServer.adminURL, source)
    const { first, sent } = await startBatch(page)
    await page.goBack()
    await expect(page.getByRole('heading', { name: 'Buckets', exact: true })).toBeVisible()
    if (outcome === 'session expiration') {
      await first.fulfill({ status: 401, json: {} })
    } else if (outcome === 'late response') {
      await page.getByRole('button', { name: 'Sign out' }).click()
    } else {
      const exit = await holdSignOut(page)
      expect((await first.fetch()).ok()).toBe(true)
      const lost = page.waitForEvent('requestfailed', (request) => request.url() === first.request().url())
      await first.abort('connectionreset')
      await lost
      await page.goForward()
      await expect(page.getByRole('heading', { name: source })).toBeVisible()
      expect(sent).toEqual([source + '/first'])
      await expect(uploadNotice(page, 'first')).toHaveCount(0)
      if (outcome === 'sign-out failure') {
        await exit.fulfill({ status: 503, json: {} })
        await expect(page.getByText('Could not sign out.')).toBeVisible()
        await expect(uploadNotice(page, 'first')).toContainText(/may create a new version/i)
        await expect(page.getByRole('button', { name: 'Actions for third' })).toBeVisible()
        await expect(page.getByText('2 objects', { exact: true })).toBeVisible()
        expect(sent).toEqual(files.map((file) => source + '/' + file))
        return
      }
      await exit.continue()
    }
    await page.getByLabel('Password').fill('system-test-admin-password')
    await page.getByRole('button', { name: 'Sign in' }).click()
    await expect(page.getByRole('button', { name: 'Sign out' })).toBeVisible()
    if (outcome === 'late response') {
      const completed = page.waitForResponse(first.request().url())
      await first.fulfill({ status: 401, json: {} })
      await (await completed).finished()
      await page.getByRole('link', { name: source, exact: true }).click()
      await expect(page.getByText('No objects yet')).toBeVisible()
    }
    expect(sent).toEqual([source + '/first'])
    await expect(uploadNotice(page, 'first')).toHaveCount(0)
  })
}
