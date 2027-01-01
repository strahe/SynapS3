import type { Page, Response, Route } from '@playwright/test'
import type { BucketDetail, S3User, S3UserCredentials } from '../src/api/client'
import { createOwnedBucket, expect, signIn, test } from './fixtures'

test.use({ screenshot: 'off', trace: 'off', video: 'off' })

test.afterEach(async ({ page }) => {
  await page.close()
})

async function checkCredentials(page: Page, response: Response) {
  const result: S3UserCredentials = await response.json()
  const dialog = page.getByRole('dialog', { name: 'S3 credentials generated' })
  await dialog.waitFor()
  const access = await dialog.getByRole('note', { name: /^Access key:/ }).getAttribute('aria-label')
  const secret = await dialog.getByRole('note', { name: /^Secret key:/ }).getAttribute('aria-label')
  await dialog.getByRole('button', { name: 'Close' }).first().click()
  await dialog.waitFor({ state: 'detached' })
  expect(!!result.access_key && access === `Access key: ${result.access_key}`).toBe(true)
  expect(!!result.secret_key && secret === `Secret key: ${result.secret_key}`).toBe(true)
  expect(await page.evaluate((key) => !document.body.innerHTML.includes(key), result.secret_key)).toBe(true)
  return result
}

async function createUser(page: Page, whilePending?: () => Promise<void>) {
  await page.getByRole('link', { name: 'S3 users', exact: true }).click()
  await page.getByRole('button', { name: 'Create S3 user' }).click()
  const createDialog = page.getByRole('dialog', { name: 'Create S3 user' })
  await createDialog.getByLabel('Name').fill('E2E backup client')
  await createDialog.getByLabel('Role').click()
  await page.getByRole('option', { name: 'User+', exact: true }).click()
  const createdResponse = page.waitForResponse(
    (response) => response.url().endsWith('/api/v1/s3-users') && response.request().method() === 'POST'
  )
  await createDialog.getByRole('button', { name: 'Create user' }).click()
  await whilePending?.()
  const response = await createdResponse
  expect(response.status()).toBe(201)
  return checkCredentials(page, response)
}

test('returning to a pending creation keeps the original one-time result', async ({ page, systemServer }) => {
  await signIn(page, systemServer.adminURL)
  const held = Promise.withResolvers<Route>()
  await page.route('**/api/v1/s3-users', (route) => {
    if (route.request().method() === 'POST') held.resolve(route)
    else return route.continue()
  })
  await createUser(page, async () => {
    const route = await held.promise
    await page.goBack()
    await expect(page.getByRole('heading', { name: 'Overview', exact: true })).toBeVisible()
    await page.goForward()
    await expect(page.getByRole('button', { name: 'Create S3 user' })).toBeDisabled()
    await route.continue()
  })
  await expect(page.getByRole('button', { name: 'Create S3 user' })).toBeEnabled()
})

test('rotating an S3 secret keeps one confirmation and shows the new credentials once', async ({
  page,
  systemServer,
}) => {
  await signIn(page, systemServer.adminURL)
  const created = await createUser(page)
  const actions = page.getByRole('button', { name: /^Actions for E2E backup client/ })
  const position = await actions.boundingBox()
  if (!position) throw new Error('Missing user actions')
  await actions.click()
  await page.getByRole('menuitem', { name: 'Rotate secret' }).click()
  const confirmation = page.getByRole('alertdialog', { name: 'Rotate S3 secret' })
  const rotate = confirmation.getByRole('button', { name: 'Rotate secret' })
  const cancel = confirmation.getByRole('button', { name: 'Cancel' })
  let requests = 0
  const held = Promise.withResolvers<() => Promise<void>>()
  await page.route('**/api/v1/s3-users/*/secret', async (route) => {
    requests++
    const response = await route.fetch()
    held.resolve(() => route.fulfill({ response }))
  })
  await rotate.evaluate((button: HTMLButtonElement) => {
    button.click()
    button.click()
  })
  const release = await held.promise
  await cancel.evaluate((button: HTMLButtonElement) => button.click())
  await page.keyboard.press('Escape')
  await page.mouse.click(position.x + position.width / 2, position.y + position.height / 2)
  await expect(confirmation).toBeVisible()
  await expect(cancel).toBeDisabled()
  await expect(rotate).toBeDisabled()
  await expect(page.getByRole('menuitem', { name: 'Rotate secret' })).toHaveCount(0)
  expect(requests).toBe(1)
  await page.goBack()
  await expect(page.getByRole('heading', { name: 'Overview', exact: true })).toBeVisible()
  await page.goForward()
  await expect(rotate).toBeDisabled()
  const rotated = page.waitForResponse('**/api/v1/s3-users/*/secret')
  await release()
  const next = await checkCredentials(page, await rotated)
  expect(next.access_key === created.access_key).toBe(true)
  expect(next.secret_key !== created.secret_key).toBe(true)
  await actions.click()
  await page.getByRole('menuitem', { name: 'Rotate secret' }).click()
  await expect(cancel).toBeEnabled()
  await cancel.click()
  await expect(confirmation).toBeHidden()
  await expect(page.getByRole('dialog', { name: 'S3 credentials generated' })).toHaveCount(0)
  expect(requests).toBe(1)
})

test('a failed rotation after navigation keeps the error and retry with the original user', async ({
  page,
  systemServer,
}) => {
  await signIn(page, systemServer.adminURL)
  await createUser(page)
  const held = Promise.withResolvers<Route>()
  const endpoint = '**/api/v1/s3-users/*/secret'
  let requests = 0
  await page.route(endpoint, (route) => {
    requests++
    if (requests === 1) held.resolve(route)
    else return route.fulfill({ status: 404, json: { error: 'S3 user not found' } })
  })
  await page.getByRole('button', { name: 'Actions for SYSTEMTESTOWNER' }).click()
  const rotate = page.getByRole('menuitem', { name: 'Rotate secret' })
  await rotate.click()
  const dialog = page.getByRole('alertdialog', { name: 'Rotate S3 secret' })
  const submit = dialog.getByRole('button', { name: 'Rotate secret' })
  await submit.click()
  const route = await held.promise
  await page.goBack()
  await expect(page.getByRole('heading', { name: 'Overview', exact: true })).toBeVisible()
  await page.goForward()
  await expect(submit).toBeDisabled()
  await route.fulfill({ status: 404, json: { error: 'S3 user not found' } })
  const advice = 'This S3 user no longer exists. Refresh the user list.'
  await expect(dialog.getByRole('alert')).toContainText(advice)
  await expect(dialog).toContainText('SYSTEMTESTOWNER')
  expect(requests).toBe(1)
  const retry = page.waitForResponse(endpoint)
  await submit.click()
  expect((await retry).url() === route.request().url()).toBe(true)
  await expect(dialog.getByRole('alert')).toContainText(advice)
  await dialog.getByRole('button', { name: 'Cancel' }).click()
  await page.getByRole('button', { name: /^Actions for E2E backup client/ }).click()
  await rotate.click()
  await expect(dialog).toContainText('E2E backup client')
  await expect(dialog.getByRole('alert')).toHaveCount(0)
  expect(requests).toBe(2)
})

for (const signOut of [false, true]) {
  test(`an off-page S3 rotation ${signOut ? 'stays out of a new session' : 'is shown once on return'}`, async ({
    page,
    systemServer,
  }) => {
    await signIn(page, systemServer.adminURL)
    const held = Promise.withResolvers<Route>()
    const endpoint = '**/api/v1/s3-users/*/secret'
    await page.route(endpoint, (route) => held.resolve(route))
    const users = page.getByRole('link', { name: 'S3 users', exact: true })
    await users.click()
    const actions = page.getByRole('button', { name: 'Actions for SYSTEMTESTOWNER' })
    await actions.click()
    await page.getByRole('menuitem', { name: 'Rotate secret' }).click()
    const rotation = page.getByRole('alertdialog', { name: 'Rotate S3 secret' })
    await rotation.getByRole('button', { name: 'Rotate secret' }).click()
    const route = await held.promise
    await page.goBack()
    const overview = page.getByRole('heading', { name: 'Overview', exact: true })
    await expect(overview).toBeVisible()
    if (signOut) {
      await page.getByRole('button', { name: 'Sign out' }).click()
      await page.getByLabel('Username').fill('admin')
      await page.getByLabel('Password').fill('system-test-admin-password')
      await page.getByRole('button', { name: 'Sign in' }).click()
      await expect(overview).toBeVisible()
    }
    const finished = page.waitForResponse(endpoint)
    const result: S3UserCredentials = {
      access_key: 'SYSTEMTESTOWNER',
      secret_key: 'fixture-value',
      name: '',
      role: 'userplus',
    }
    await route.fulfill({ json: result })
    const response = await finished
    await response.finished()
    await users.click()
    if (!signOut) {
      await page.getByRole('dialog', { name: 'S3 credentials generated' }).waitFor()
      await page.goBack()
      await expect(overview).toBeVisible()
      await page.goForward()
    }
    await expect(actions).toBeVisible()
    await expect(rotation).toHaveCount(0)
    await expect(page.getByRole('dialog', { name: 'S3 credentials generated' })).toHaveCount(0)
    expect(await page.evaluate((key) => !document.body.innerHTML.includes(key), result.secret_key)).toBe(true)
  })
}

test('closing a pending deletion leaves only that user unavailable', async ({ page, systemServer }) => {
  await signIn(page, systemServer.adminURL)
  await createUser(page)
  const held = Promise.withResolvers<Route>()
  let requests = 0
  await page.route('**/api/v1/s3-users/SYSTEMTESTOWNER', (route) => {
    requests++
    held.resolve(route)
  })
  const actions = page.getByRole('button', { name: 'Actions for SYSTEMTESTOWNER' })
  const remove = page.getByRole('menuitem', { name: 'Delete', exact: true })
  const dialog = page.getByRole('alertdialog', { name: 'Delete S3 user' })
  await actions.click()
  await remove.click()
  await dialog.getByRole('button', { name: 'Delete user' }).evaluate((button: HTMLButtonElement) => {
    button.click()
    button.click()
  })
  const route = await held.promise
  const cancel = dialog.getByRole('button', { name: 'Cancel' })
  await expect(cancel).toBeEnabled()
  await cancel.click()
  await expect(dialog).toBeHidden()
  await page.goBack()
  await expect(page.getByRole('heading', { name: 'Overview', exact: true })).toBeVisible()
  await page.goForward()
  await actions.click()
  await expect(remove).toBeDisabled()
  await page.keyboard.press('Escape')
  await page.getByRole('button', { name: /^Actions for E2E backup client/ }).click()
  await remove.click()
  await expect(dialog.getByRole('button', { name: 'Delete user' })).toBeEnabled()
  await route.continue()
  await expect(page.getByText('S3 user SYSTEMTESTOWNER deleted', { exact: true })).toBeVisible()
  await expect(dialog).toBeVisible()
  await cancel.click()
  await expect(actions).toHaveCount(0)
  expect(requests).toBe(1)
})

test('a bucket transfer blocks a stale user deletion and frees the original owner for deletion', async ({
  page,
  systemServer,
}) => {
  const name = 'transfer-owner-e2e'
  const bucketURL = new URL(`/api/v1/buckets/${name}`, systemServer.adminURL).href
  const usersURL = new URL('/api/v1/s3-users', systemServer.adminURL).href
  const users = async () => {
    const response = await page.request.get(usersURL)
    expect(response.ok()).toBe(true)
    return (await response.json()) as S3User[]
  }
  const deleteUser = async (page: Page, label: RegExp) => {
    await page.getByRole('button', { name: label }).click()
    await page.getByRole('menuitem', { name: 'Delete', exact: true }).click()
    return page.getByRole('alertdialog', { name: 'Delete S3 user' })
  }

  await createOwnedBucket(page, systemServer.adminURL, name)
  const created = await createUser(page)
  const previous = 'SYSTEMTESTOWNER'
  const original = await users()
  expect(original.find((user) => user.access_key === previous)?.bucket_count).toBe(1)
  expect(original.find((user) => user.access_key === created.access_key)?.bucket_count).toBe(0)
  const previousActions = page.getByRole('button', { name: `Actions for ${previous}` })
  await previousActions.click()
  await expect(page.getByRole('menuitem', { name: /Delete.*Transfer this user's buckets/ })).toBeDisabled()
  await page.keyboard.press('Escape')
  const stale = await deleteUser(page, /^Actions for E2E backup client/)

  const other = await page.context().newPage()
  await other.goto(new URL(`/buckets/${name}`, systemServer.adminURL).href)
  await other.getByRole('tab', { name: 'Settings' }).click()
  await other.getByRole('button', { name: 'Change owner' }).click()
  const change = other.getByRole('dialog', { name: 'Change bucket owner' })
  await change.getByLabel('Owner').click()
  await other.getByRole('option', { name: /^E2E backup client/ }).click()
  await change.getByRole('button', { name: 'Review' }).click()
  const transferred = other.waitForResponse(
    (response) => response.url() === `${bucketURL}/owner` && response.request().method() === 'PUT'
  )
  await other.getByRole('button', { name: 'Confirm owner' }).click()
  expect((await transferred).status()).toBe(200)
  const bucket: BucketDetail = await (await page.request.get(bucketURL)).json()
  expect(bucket.owner_access_key === created.access_key).toBe(true)
  const updated = await users()
  expect(updated.find((user) => user.access_key === previous)?.bucket_count).toBe(0)
  expect(updated.find((user) => user.access_key === created.access_key)?.bucket_count).toBe(1)

  const result = (target: Page, key: string) =>
    target.waitForResponse(
      (response) => response.url() === `${usersURL}/${key}` && response.request().method() === 'DELETE'
    )
  const conflict = result(page, created.access_key)
  await stale.getByRole('button', { name: 'Delete user' }).click()
  expect((await conflict).status()).toBe(409)
  await expect(stale.getByRole('alert')).toContainText("Transfer this user's buckets before deleting it.")
  await stale.getByRole('button', { name: 'Cancel' }).click()
  await page.reload()
  await other.getByRole('link', { name: 'S3 users', exact: true }).click()
  const outdated = await deleteUser(other, /^Actions for SYSTEMTESTOWNER$/)
  const confirmation = await deleteUser(page, /^Actions for SYSTEMTESTOWNER$/)
  const deleted = result(page, previous)
  await confirmation.getByRole('button', { name: 'Delete user' }).click()
  expect((await deleted).status()).toBe(204)
  await expect(previousActions).toHaveCount(0)
  const remaining = await users()
  expect(remaining.some((user) => user.access_key === previous)).toBe(false)
  expect(remaining.find((user) => user.access_key === created.access_key)?.bucket_count).toBe(1)
  const missing = result(other, previous)
  await outdated.getByRole('button', { name: 'Delete user' }).click()
  expect((await missing).status()).toBe(404)
  await expect(outdated.getByRole('alert')).toContainText('This S3 user no longer exists. Refresh the user list.')
  await other.close()
})

test('S3 user name appears in user and owner flows while copying the full access key', async ({
  page,
  systemServer,
}) => {
  await signIn(page, systemServer.adminURL)
  const created = await createUser(page)
  const initialLabel = `E2E backup client (…${created.access_key.slice(-6)})`
  const userRow = page.getByRole('row').filter({ hasText: 'E2E backup client' })
  await expect.poll(async () => (await userRow.innerText()).includes(initialLabel)).toBe(true)
  await userRow.getByRole('button', { name: /^Actions for / }).click()
  await page.getByRole('menuitem', { name: 'Edit' }).click()
  const editDialog = page.getByRole('dialog', { name: 'Edit S3 user' })
  await editDialog.getByLabel('Name').fill('E2E archive client')
  await editDialog.getByRole('button', { name: 'Save' }).click()
  await expect(page.getByRole('row').filter({ hasText: 'E2E archive client' })).toBeVisible()

  await page.getByRole('link', { name: 'Buckets', exact: true }).click()
  await page.getByRole('button', { name: 'Create bucket' }).first().click()
  await page.getByRole('dialog', { name: 'Create bucket' }).getByLabel('Owner').click()
  const label = `E2E archive client (…${created.access_key.slice(-6)})`
  const option = page.getByRole('option', { name: /^E2E archive client/ })
  expect((await option.innerText()) === `${label} (User+)`).toBe(true)
  await option.click()
  await page.getByRole('dialog', { name: 'Create bucket' }).getByLabel('Bucket name').fill('named-owner-e2e')
  await page.getByRole('dialog', { name: 'Create bucket' }).getByRole('button', { name: 'Create', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'named-owner-e2e' })).toBeVisible()
  await page.getByRole('tab', { name: 'Settings' }).click()
  const ownerNote = page.getByRole('note', { name: /^Owner:/ }).first()
  expect((await ownerNote.getAttribute('aria-label')) === `Owner: ${created.access_key}`).toBe(true)
  await expect.poll(async () => (await ownerNote.innerText()) === label).toBe(true)
  await page.context().grantPermissions(['clipboard-read', 'clipboard-write'])
  await page.getByRole('button', { name: 'Copy Owner', exact: true }).click()
  await expect
    .poll(() => page.evaluate(async (key) => (await navigator.clipboard.readText()) === key, created.access_key))
    .toBe(true)

  await page.getByRole('link', { name: 'Buckets', exact: true }).first().click()
  const bucketRow = page.getByRole('row').filter({ hasText: 'named-owner-e2e' })
  await expect.poll(async () => (await bucketRow.innerText()).includes(label)).toBe(true)
  await bucketRow.getByRole('button', { name: 'Actions for named-owner-e2e' }).click()
  await page.getByRole('menuitem', { name: 'Settings' }).click()
  await page.getByRole('button', { name: 'Change owner' }).click()
  await page.getByRole('dialog', { name: 'Change bucket owner' }).getByLabel('Owner').click()
  await page.getByRole('option', { name: 'Internal root' }).click()
  await page.getByRole('dialog', { name: 'Change bucket owner' }).getByRole('button', { name: 'Review' }).click()
  const review = page.getByRole('dialog', { name: 'Review bucket owner' })
  expect((await review.innerText()).includes(label)).toBe(true)
  await page.getByRole('dialog', { name: 'Review bucket owner' }).getByRole('button', { name: 'Back' }).click()
  await page.getByRole('dialog', { name: 'Change bucket owner' }).getByRole('button', { name: 'Cancel' }).click()

  await page.getByRole('link', { name: 'Buckets', exact: true }).first().click()
  await page.route('**/api/v1/s3-users', (route) =>
    route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify([
        { access_key: created.access_key, name: 'L'.repeat(128), role: 'userplus', bucket_count: 1 },
      ]),
    })
  )
  await page.reload()
  const longNameOwnerCell = page.getByRole('row').filter({ hasText: 'named-owner-e2e' }).getByRole('cell').nth(1)
  await expect.poll(async () => (await longNameOwnerCell.innerText()).includes(created.access_key.slice(-6))).toBe(true)
  await expect
    .poll(() => longNameOwnerCell.evaluate((cell) => cell.getBoundingClientRect().width))
    .toBeLessThanOrEqual(256)
  await page.unroute('**/api/v1/s3-users')

  await page.route('**/api/v1/s3-users', (route) =>
    route.fulfill({ status: 500, contentType: 'application/json', body: '{"error":"unavailable"}' })
  )
  await page.reload()
  const fallbackRow = page.getByRole('row').filter({ hasText: 'named-owner-e2e' })
  await expect.poll(async () => (await fallbackRow.innerText()).includes(created.access_key)).toBe(true)
  await fallbackRow.getByRole('button', { name: 'Actions for named-owner-e2e' }).click()
  await page.getByRole('menuitem', { name: 'Settings' }).click()
  await page.getByRole('button', { name: 'Change owner' }).click()
  const owner = page.getByRole('dialog', { name: 'Change bucket owner' }).getByLabel('Owner')
  await expect.poll(async () => (await owner.innerText()).includes(created.access_key)).toBe(true)
})
