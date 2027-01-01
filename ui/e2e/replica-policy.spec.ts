import type { Locator, Page, Route } from '@playwright/test'
import type { BucketDetail } from '../src/api/client'
import { createOwnedBucket, expect, test } from './fixtures'

function policy(page: Page, name: string) {
  const endpoint = new URL(`/api/v1/buckets/${name}`, page.url()).toString()
  const target = page.getByRole('combobox', { name: 'Replicas', exact: true })
  const minimum = page.getByRole('combobox', { name: 'Release cache after' })
  const save = page.getByRole('button', { name: 'Save', exact: true })

  async function select(control: Locator, copies: number) {
    await control.click()
    await page.getByRole('option', { name: new RegExp(`^${copies} replica`) }).click()
  }

  async function saveAndReadBack(copies: number, durable: number) {
    const saved = page.waitForResponse(`${endpoint}/copy-policy`)
    await save.click()
    const response = await saved
    expect(response.request().method()).toBe('PUT')
    expect(response.status()).toBe(200)
    await expect(save).toBeDisabled()
    const bucket: BucketDetail = await (await page.request.get(endpoint)).json()
    expect([bucket.default_copies, bucket.minimum_durable_copies]).toEqual([copies, durable])
    return response.request().postDataJSON()
  }

  return { endpoint, target, minimum, save, select, saveAndReadBack }
}

async function openPolicy(page: Page, adminURL: string, name: string) {
  await createOwnedBucket(page, adminURL, name)
  await page.getByRole('tab', { name: 'Settings', exact: true }).click()
  const editor = policy(page, name)
  await expect(editor.target).toHaveText('3 replicas')
  await expect(editor.minimum).toHaveText('3 replicas (all replicas)')
  return editor
}

for (const minimum of [3, 2]) {
  test(`raising the replica target saves 3/${minimum} as 4/${minimum === 3 ? 4 : 2}`, async ({
    page,
    systemServer,
  }) => {
    const editor = await openPolicy(page, systemServer.adminURL, 'replica-target')
    if (minimum === 2) {
      await editor.select(editor.minimum, 2)
      await editor.saveAndReadBack(3, 2)
    }
    await editor.select(editor.target, 4)
    const submitted = await editor.saveAndReadBack(4, minimum === 3 ? 4 : 2)
    expect(submitted).toEqual(minimum === 3 ? { default_copies: 4, minimum_durable_copies: 4 } : { default_copies: 4 })
  })
}

for (const [copies, minimum] of [
  [4, 3],
  [3, 2],
] as const) {
  test(`locked replica counts cannot change a ${copies}/${minimum} policy by keyboard or pointer`, async ({
    page,
    systemServer,
  }) => {
    const editor = await openPolicy(page, systemServer.adminURL, 'replica-lock')
    if (copies !== 3) await editor.select(editor.target, copies)
    await editor.select(editor.minimum, minimum)
    await editor.saveAndReadBack(copies, minimum)
    await editor.target.press('1')
    await expect(editor.target).toHaveText(`${copies} replicas`)
    await editor.target.click()
    const locked = page.getByRole('option', { name: '1 replica', exact: true })
    await expect(locked).toBeDisabled()
    await locked.click({ force: true })
    await expect(editor.target).toHaveText(`${copies} replicas`)
    await page.keyboard.press('Escape')
    await editor.select(editor.target, copies)
    await expect(editor.minimum).toHaveText(`${minimum} replicas`)
    await expect(editor.save).toBeDisabled()
  })
}

test('a fixed threshold that becomes all replicas follows the next target', async ({ page, systemServer }) => {
  const editor = await openPolicy(page, systemServer.adminURL, 'replica-policy-reselect')
  await editor.select(editor.target, 4)
  await editor.select(editor.minimum, 1)
  await editor.saveAndReadBack(4, 1)
  await editor.select(editor.target, 6)
  await editor.select(editor.minimum, 4)
  await editor.select(editor.target, 4)
  await expect(editor.minimum).toHaveText('4 replicas (all replicas)')
  await editor.select(editor.minimum, 4)
  await editor.select(editor.target, 5)
  expect(await editor.saveAndReadBack(5, 5)).toEqual({ default_copies: 5, minimum_durable_copies: 5 })
})

async function raiseTargetInAnotherWindow(page: Page, name: string, durable: 1 | 2 | 5) {
  const other = await page.context().newPage()
  await other.goto(page.url())
  const remote = policy(other, name)
  await remote.select(remote.target, 5)
  await remote.select(remote.minimum, durable)
  await remote.saveAndReadBack(5, durable)
  await other.close()
}

for (const durable of [2, 5] as const) {
  test(`a delayed save cannot replace a newer 5/${durable} policy`, async ({ page, systemServer }) => {
    const name = 'replica-delayed-response'
    const editor = await openPolicy(page, systemServer.adminURL, name)
    const pending = Promise.withResolvers<Route>()
    await page.route(editor.endpoint + '/copy-policy', (route) => pending.resolve(route), { times: 1 })
    await editor.select(editor.target, 4)
    await editor.save.click()
    const request = await pending.promise
    const saved = await request.fetch()
    expect(await saved.json()).toMatchObject({ default_copies: 4, minimum_durable_copies: 4 })
    await raiseTargetInAnotherWindow(page, name, durable)
    const snapshot: BucketDetail = await (await page.request.get(editor.endpoint)).json()
    await page.route(editor.endpoint, (route) => route.fulfill({ json: snapshot }))
    const newer = page.waitForResponse(editor.endpoint)
    await page.getByRole('button', { name: 'Refresh', exact: true }).click()
    expect(await (await newer).json()).toMatchObject({ default_copies: 5, minimum_durable_copies: durable })
    await expect(page.getByText(/replica target changed/i)).toBeVisible()
    const refreshed = page.waitForResponse(editor.endpoint)
    await request.fulfill({ response: saved })
    expect(await (await refreshed).json()).toMatchObject({ default_copies: 5, minimum_durable_copies: durable })
    await expect(editor.target).toHaveText('5 replicas')
    await expect(editor.minimum).toHaveText(durable === 5 ? '5 replicas (all replicas)' : '2 replicas')
    await page.unrouteAll({ behavior: 'wait' })
    await editor.select(editor.target, 6)
    const payload = await editor.saveAndReadBack(6, durable === 5 ? 6 : 2)
    expect(payload).toEqual(durable === 5 ? { default_copies: 6, minimum_durable_copies: 6 } : { default_copies: 6 })
  })
}

test('a failed read after saving cannot turn a fixed threshold into all replicas', async ({ page, systemServer }) => {
  await page.route('**/api/v1/events', (route) => route.fulfill({ status: 204 }))
  const editor = await openPolicy(page, systemServer.adminURL, 'replica-reload')
  await editor.select(editor.target, 4)
  await editor.select(editor.minimum, 2)
  await page.route(editor.endpoint, (route) => route.fulfill({ status: 503 }))
  await editor.saveAndReadBack(4, 2)
  await expect(page.getByText('Could not load bucket details', { exact: true })).toBeVisible()
  await expect(editor.target).toBeDisabled()
  await expect(editor.minimum).toBeDisabled()
  await expect(editor.save).toBeDisabled()

  await page.unrouteAll({ behavior: 'wait' })
  await page.getByRole('button', { name: 'Refresh', exact: true }).click()
  await expect(editor.target).toHaveText('4 replicas')
  await expect(editor.minimum).toHaveText('2 replicas')
  await editor.select(editor.target, 6)
  expect(await editor.saveAndReadBack(6, 2)).toEqual({ default_copies: 6 })
})

test('saving all replicas uses the target at the time of the write', async ({ page, systemServer }) => {
  const name = 'replica-policy-save'
  const editor = await openPolicy(page, systemServer.adminURL, name)
  await editor.select(editor.target, 4)
  await editor.select(editor.minimum, 1)
  await editor.saveAndReadBack(4, 1)
  await editor.select(editor.minimum, 4)
  const pending = Promise.withResolvers<Route>()
  await page.route(`${editor.endpoint}/copy-policy`, (route) => pending.resolve(route), { times: 1 })
  const saved = editor.saveAndReadBack(5, 5)
  const request = await pending.promise
  await raiseTargetInAnotherWindow(page, name, 5)
  await request.continue()
  expect(await saved).toEqual({ minimum_durable_copies: null })
})

for (const choice of ['all', 'fixed'] as const) {
  test(`a matched ${choice} threshold draft no longer overrides later changes`, async ({ page, systemServer }) => {
    const name = 'replica-policy-matched'
    const editor = await openPolicy(page, systemServer.adminURL, name)
    await editor.select(editor.target, 4)
    await editor.select(editor.minimum, 1)
    await editor.saveAndReadBack(4, 1)
    await editor.select(editor.minimum, choice === 'all' ? 4 : 2)

    const other = await page.context().newPage()
    await other.goto(page.url())
    const remote = policy(other, name)
    const threshold = choice === 'all' ? 5 : 2
    await remote.select(remote.target, 5)
    await remote.select(remote.minimum, threshold)
    await remote.saveAndReadBack(5, threshold)
    const refresh = page.getByRole('button', { name: 'Refresh', exact: true })
    await refresh.click()
    await expect(editor.target).toHaveText('5 replicas')
    await expect(editor.save).toBeDisabled()

    await remote.select(remote.minimum, 1)
    await remote.saveAndReadBack(5, 1)
    await other.close()
    await refresh.click()
    await expect(editor.minimum).toHaveText('1 replica')
    await expect(editor.save).toBeDisabled()
    await editor.select(editor.target, 6)
    expect(await editor.saveAndReadBack(6, 1)).toEqual({ default_copies: 6 })
  })
}

for (const choice of ['all', 'fixed', 'conflicting'] as const) {
  test(`refreshing a replica policy preserves the ${choice} release threshold draft`, async ({
    page,
    systemServer,
  }) => {
    const name = 'replica-policy-draft'
    const editor = await openPolicy(page, systemServer.adminURL, name)
    await editor.select(editor.target, 4)
    await editor.select(editor.minimum, 1)
    await editor.saveAndReadBack(4, 1)
    await editor.select(editor.minimum, choice === 'all' ? 4 : 2)

    const refresh = page.getByRole('button', { name: 'Refresh', exact: true })
    const bucket: BucketDetail = await (await page.request.get(editor.endpoint)).json()
    await page.route(editor.endpoint, (route) => route.fulfill({ json: { ...bucket, object_count: 123 } }))
    await refresh.click()
    await expect(page.getByText('123 objects', { exact: true })).toBeVisible()
    await expect(editor.minimum).toHaveText(choice === 'all' ? '4 replicas (all replicas)' : '2 replicas')
    await expect(editor.save).toBeEnabled()
    await page.unrouteAll({ behavior: 'wait' })

    await raiseTargetInAnotherWindow(page, name, choice === 'fixed' ? 1 : 5)
    await refresh.click()
    await expect(editor.target).toHaveText('5 replicas')
    if (choice === 'all') {
      await expect(editor.minimum).toHaveText('5 replicas (all replicas)')
      await expect(editor.save).toBeDisabled()
    } else {
      await expect(editor.minimum).toHaveText('2 replicas')
      if (choice === 'conflicting') {
        await expect(editor.save).toBeDisabled()
        await expect(page.getByText(/Cache release changed to 5 of 5 replicas/)).toBeVisible()
        await page.getByRole('button', { name: 'Keep my selection' }).click()
      }
      expect(await editor.saveAndReadBack(5, 2)).toEqual({ minimum_durable_copies: 2 })
    }
  })
}
