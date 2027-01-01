import assert from 'node:assert/strict'
import type { Page, Request, Route } from '@playwright/test'
import type { SettingsData } from '../src/api/client'
import { expect, signIn, test } from './fixtures'

function settingsWrite(request: Request) {
  return request.method() === 'PUT' && request.url().endsWith('/api/v1/settings')
}

function waitForSave(page: Page) {
  return page.waitForResponse((response) => settingsWrite(response.request()))
}

async function refreshSettings(page: Page) {
  const refreshed = page.waitForResponse('**/api/v1/settings')
  await page.clock.fastForward(30_001)
  await (await refreshed).finished()
}

async function selectNetwork(page: Page, network: 'Calibration' | 'Mainnet') {
  await page.getByRole('combobox', { name: 'Network', exact: true }).click()
  await page.getByRole('option', { name: network }).click()
}

test('worker concurrency settings are saved and read back', async ({ page, systemServer }) => {
  await signIn(page, systemServer.adminURL)
  await page.getByRole('link', { name: 'Settings', exact: true }).click()
  await page.getByRole('tab', { name: 'Workers', exact: true }).click()
  const uploadConcurrency = page.getByLabel('Upload concurrency', { exact: true })
  const taskConcurrency = page.getByLabel('Task concurrency', { exact: true })
  await expect(uploadConcurrency).toHaveValue('4')
  await expect(taskConcurrency).toHaveValue('4')
  await expect(page.getByText('Storage mutation concurrency', { exact: true })).toHaveCount(0)
  await expect(page.getByText('Removal concurrency', { exact: true })).toHaveCount(0)
  await taskConcurrency.fill('3')
  const persisted = waitForSave(page)
  await page.getByRole('button', { name: 'Save', exact: true }).click()
  expect((await persisted).status()).toBe(200)
  await expect(page.getByText('Unsaved changes')).toHaveCount(0)
  await uploadConcurrency.fill('6')
  await page.getByRole('button', { name: 'Save', exact: true }).click()
  const settingsReview = page.getByRole('alertdialog', { name: 'Save reviewed settings' })
  await expect(settingsReview.getByText('Upload concurrency', { exact: true })).toBeVisible()
  await expect(settingsReview.getByText('Increases concurrent uploads.', { exact: true })).toBeVisible()
  const savedSettings = waitForSave(page)
  await settingsReview.getByRole('button', { name: 'Save settings', exact: true }).click()
  const response = await savedSettings
  expect(response.status()).toBe(200)
  expect(response.request().postDataJSON()).toEqual({ worker: { tasks: { upload_concurrency: 6 } } })
  await expect(settingsReview).toBeHidden()
  await expect(page.getByText('Settings were saved. Restart SynapS3 to apply runtime changes.')).toBeVisible()
  await page.reload()
  await page.getByRole('tab', { name: 'Workers', exact: true }).click()
  await expect(uploadConcurrency).toHaveValue('6')
  await expect(taskConcurrency).toHaveValue('3')
})

test('S3 stall timeout settings are saved and read back', async ({ page, systemServer }) => {
  await signIn(page, systemServer.adminURL)
  await page.getByRole('link', { name: 'Settings', exact: true }).click()
  const readTimeout = page
    .getByRole('group')
    .filter({ has: page.getByText('Read stall timeout', { exact: true }) })
    .getByRole('textbox')
  const writeTimeout = page
    .getByRole('group')
    .filter({ has: page.getByText('Write stall timeout', { exact: true }) })
    .getByRole('textbox')
  await expect(readTimeout).toHaveValue('1m0s')
  await expect(writeTimeout).toHaveValue('1m0s')
  await readTimeout.fill('30s')
  await writeTimeout.fill('2m0s')
  const savedSettings = waitForSave(page)
  await page.getByRole('button', { name: 'Save', exact: true }).click()
  expect((await savedSettings).status()).toBe(200)
  await expect(page.getByText('Settings were saved. Restart SynapS3 to apply runtime changes.')).toBeVisible()
  await page.reload()
  await expect(readTimeout).toHaveValue('30s')
  await expect(writeTimeout).toHaveValue('2m0s')
})

test('per-user bucket limit is reviewed, saved and read back', async ({ page, systemServer }) => {
  await signIn(page, systemServer.adminURL)
  await page.getByRole('link', { name: 'Settings', exact: true }).click()
  const bucketLimit = page
    .getByRole('group')
    .filter({ has: page.getByText('Max buckets per user', { exact: true }) })
    .getByRole('spinbutton')
  await expect(bucketLimit).toHaveValue('10')
  await bucketLimit.fill('10.2')
  const logging = page.getByRole('tab', { name: 'Logging', exact: true })
  const s3 = page.getByRole('tab', { name: 'S3 API' })
  await logging.click()
  await page.getByRole('button', { name: 'Save', exact: true }).click()
  await expect(s3).toHaveAttribute('aria-selected', 'true')
  await expect(bucketLimit).toBeFocused()
  expect(await bucketLimit.evaluate((input) => (input as HTMLInputElement).validity.stepMismatch)).toBe(true)
  await bucketLimit.fill('20')
  await logging.click()
  await page.getByRole('button', { name: 'Save', exact: true }).click()
  const settingsReview = page.getByRole('alertdialog', { name: 'Save reviewed settings' })
  await expect(
    settingsReview.getByText('Lets each User+ S3 user create more buckets, which spend wallet funds.', {
      exact: true,
    })
  ).toBeVisible()
  const savedSettings = waitForSave(page)
  await settingsReview.getByRole('button', { name: 'Save settings', exact: true }).click()
  expect((await savedSettings).status()).toBe(200)
  await page.reload()
  await s3.click()
  await expect(bucketLimit).toHaveValue('20')
})

test('review saves only local edits while another window changes unrelated settings', async ({
  page,
  systemServer,
}) => {
  await page.clock.install()
  const url = new URL('/settings', systemServer.adminURL).href
  await signIn(page, url, 'Settings')
  const limit = page.getByLabel('Max buckets per user', { exact: true })
  await limit.fill('12')
  const region = page.getByLabel('Region', { exact: true })
  await region.fill('us-west-2')
  await region.fill('us-east-1')
  await page.getByRole('button', { name: 'Save', exact: true }).click()
  const review = page.getByRole('alertdialog')
  await expect(review.getByRole('heading', { name: 'Max buckets per user' })).toBeVisible()
  await expect(review.getByRole('heading', { name: 'Region' })).toHaveCount(0)

  const other = await page.context().newPage()
  await other.goto(url)
  await other.getByRole('checkbox', { name: 'Encrypt new buckets' }).check()
  await other.getByRole('tab', { name: 'Filecoin' }).click()
  await other.getByRole('combobox', { name: 'Provider requirement' }).click()
  await other.getByRole('option', { name: 'Endorsed' }).click()
  const changed = waitForSave(other)
  await other.getByRole('button', { name: 'Save', exact: true }).click()
  expect((await changed).status()).toBe(200)
  await other.close()
  await refreshSettings(page)
  await expect(page.getByText('Settings were saved. Restart SynapS3 to apply runtime changes.')).toBeVisible()

  const saved = waitForSave(page)
  await review.getByRole('button', { name: 'Save settings' }).click()
  const response = await saved
  expect(response.request().postDataJSON()).toEqual({ s3: { max_buckets_per_user: 12 } })
  expect(response.status()).toBe(200)
  const latest: SettingsData = await (await page.request.get(new URL('/api/v1/settings', url).href)).json()
  expect(latest.config.s3).toMatchObject({ max_buckets_per_user: 12, encrypt_new_buckets: true })
  expect(latest.config.filecoin.anchor_provider_tier).toBe('endorsed')
})

test('a conflicting refresh requires another review, and matching changes end the review', async ({
  page,
  systemServer,
}) => {
  await page.clock.install()
  let limit = 10
  let writes = 0
  await page.route('**/api/v1/settings', async (route) => {
    if (settingsWrite(route.request())) writes++
    const response = await route.fetch()
    const data: SettingsData = await response.json()
    data.config.s3.max_buckets_per_user = limit
    await route.fulfill({ response, json: data })
  })
  await signIn(page, new URL('/settings', systemServer.adminURL).href, 'Settings')
  await page.getByLabel('Max buckets per user', { exact: true }).fill('12')
  const save = page.getByRole('button', { name: 'Save', exact: true })
  const review = page.getByRole('alertdialog')
  await save.click()
  await expect(review.getByText('10', { exact: true })).toBeVisible()
  limit = 15
  await refreshSettings(page)
  await expect(review).toBeHidden()
  await save.click()
  await expect(review.getByText('15', { exact: true })).toBeVisible()
  await expect(review.getByText(/Saving replaces the current value/)).toBeVisible()
  await expect(review.getByText('12', { exact: true })).toBeVisible()
  limit = 12
  await refreshSettings(page)
  await expect(review).toBeHidden()
  await expect(save).toBeDisabled()
  await expect(page.getByText('Unsaved changes')).toHaveCount(0)
  limit = 13
  await refreshSettings(page)
  const input = page.getByLabel('Max buckets per user', { exact: true })
  await expect(input).toHaveValue('13')
  await input.fill('14')
  limit = 16
  await refreshSettings(page)
  await expect(page.getByText(/Settings changed while you were editing/)).toBeVisible()
  await input.fill('13')
  await input.press('Tab')
  await expect(input).toHaveValue('16')
  await expect(save).toBeDisabled()
  expect(writes).toBe(0)
})

test('typing through the old bucket limit keeps the full edit after a conflicting refresh', async ({
  page,
  systemServer,
}) => {
  await page.clock.install()
  const url = new URL('/settings', systemServer.adminURL).href
  await signIn(page, url, 'Settings')
  const limit = page.getByLabel('Max buckets per user', { exact: true })
  await expect(limit).toHaveValue('10')
  await limit.fill('12')
  const other = await page.context().newPage()
  await other.goto(url)
  await other.getByLabel('Max buckets per user', { exact: true }).fill('15')
  await other.getByRole('button', { name: 'Save', exact: true }).click()
  const changed = waitForSave(other)
  await other.getByRole('button', { name: 'Save settings' }).click()
  expect((await changed).status()).toBe(200)
  await other.close()
  await refreshSettings(page)
  const conflict = page.getByText(/Settings changed while you were editing/)
  await expect(conflict).toBeVisible()
  await limit.press('ControlOrMeta+A')
  const typed = []
  for (const digit of '100') {
    await limit.press(digit)
    typed.push(await limit.inputValue())
  }
  expect(typed).toEqual(['1', '10', '100'])
  await expect(conflict).toBeVisible()
  const save = page.getByRole('button', { name: 'Save', exact: true })
  await save.click()
  const review = page.getByRole('alertdialog')
  await expect(review.locator('dd')).toHaveText(['15', '100'])
  await review.getByRole('button', { name: 'Cancel' }).click()
  await limit.clear()
  await page.clock.fastForward(350)
  await limit.pressSequentially('150')
  await expect(limit).toHaveValue('150')
  await expect(conflict).toBeVisible()
  await page.getByLabel('Write stall timeout', { exact: true }).fill('45s')
  await limit.fill('10')
  await expect(limit).toHaveValue('10')
  const saved = waitForSave(page)
  await limit.press('Enter')
  const response = await saved
  expect(response.status()).toBe(200)
  expect(response.request().postDataJSON()).toEqual({ server: { write_stall_timeout: '45s' } })
  await expect(limit).toHaveValue('15')
  await expect(save).toBeDisabled()
})

test('an ordinary setting still requires review after typing through either side of a conflict', async ({
  page,
  systemServer,
}) => {
  await page.clock.install()
  const url = new URL('/settings?tab=filecoin', systemServer.adminURL).href
  await signIn(page, url, 'Settings')
  const concurrency = page.getByLabel('Observability concurrency', { exact: true })
  await expect(concurrency).toHaveValue('3')
  await concurrency.fill('2')
  const other = await page.context().newPage()
  await other.goto(url)
  await other.getByLabel('Observability concurrency', { exact: true }).fill('5')
  const changed = waitForSave(other)
  await other.getByRole('button', { name: 'Save', exact: true }).click()
  expect((await changed).status()).toBe(200)
  await other.close()
  await refreshSettings(page)
  await expect(page.getByText(/Settings changed while you were editing/)).toBeVisible()
  const writes: unknown[] = []
  page.on('request', (request) => {
    if (settingsWrite(request)) writes.push(request.postDataJSON())
  })
  const review = page.getByRole('alertdialog')
  for (const value of ['50', '30']) {
    await concurrency.press('ControlOrMeta+A')
    await concurrency.pressSequentially(value)
    await page.getByRole('button', { name: 'Save', exact: true }).click()
    await expect(review.locator('dd')).toHaveText(['5', value])
    expect(writes).toHaveLength(0)
    if (value === '50') await review.getByRole('button', { name: 'Cancel' }).click()
  }
  const saved = waitForSave(page)
  await review.getByRole('button', { name: 'Save settings' }).click()
  expect((await saved).status()).toBe(200)
  await expect(review).toBeHidden()
  expect(writes).toEqual([{ filecoin: { observability: { concurrency: 30 } } }])
  await page.reload()
  await expect(concurrency).toHaveValue('30')
})

test('an empty numeric input cannot save as zero, while an explicit zero survives a reload', async ({
  page,
  systemServer,
}) => {
  await signIn(page, new URL('/settings?tab=cache', systemServer.adminURL).href, 'Settings')
  const policy = page.getByRole('combobox', { name: 'Eviction policy' })
  const lru = page.getByRole('option', { name: 'LRU (capacity based)' })
  const low = page.getByLabel('LRU low watermark (%)', { exact: true })
  const save = page.getByRole('button', { name: 'Save', exact: true })
  const review = page.getByRole('alertdialog')
  await policy.click()
  await lru.click()
  await expect(low).toHaveValue('50')
  await low.clear()
  await low.press('Tab')
  await expect(low).toHaveValue('')
  await save.click()
  await expect(low).toBeFocused()
  await low.press('Enter')
  await expect(review).toBeHidden()
  await expect(low).toHaveValue('')
  await page.getByRole('button', { name: 'Discard' }).click()
  await policy.click()
  await lru.click()
  await expect(low).toHaveValue('50')
  await low.clear()
  await policy.click()
  await page.getByRole('option', { name: 'After remote upload' }).click()
  await expect(low).toBeHidden()
  await expect(save).toBeDisabled()
  await expect(page.getByText('Unsaved changes')).toHaveCount(0)
  await policy.click()
  await lru.click()
  await expect(low).toHaveValue('50')
  await low.fill('0')
  await save.click()
  const saved = waitForSave(page)
  await review.getByRole('button', { name: 'Save settings' }).click()
  const response = await saved
  expect(response.status()).toBe(200)
  expect(response.request().postDataJSON()).toEqual({ cache: { eviction_policy: 'lru', lru_low_watermark_percent: 0 } })
  await page.reload()
  await expect(low).toHaveValue('0')
})

test('high-risk settings require a fresh exact SAVE before sending the reviewed network and RPC', async ({
  page,
  systemServer,
}) => {
  const writes: unknown[] = []
  page.on('request', (request) => {
    if (settingsWrite(request)) writes.push(request.postDataJSON())
  })
  const loaded = page.waitForResponse('**/api/v1/settings')
  await signIn(page, new URL('/settings', systemServer.adminURL).href, 'Settings')
  const { defaults }: SettingsData = await (await loaded).json()
  const rpc = defaults.filecoin_rpc_urls.mainnet
  if (!rpc) throw new Error('Missing Mainnet RPC default')
  await page.getByRole('tab', { name: 'Filecoin' }).click()
  await selectNetwork(page, 'Mainnet')
  const save = page.getByRole('button', { name: 'Save', exact: true })
  const review = page.getByRole('alertdialog', { name: 'Save high-risk settings' })
  const input = review.getByRole('textbox', { name: /Type to confirm SAVE/ })
  const confirm = review.getByRole('button', { name: 'Save settings' })
  const cancel = review.getByRole('button', { name: 'Cancel' })
  await save.click()
  await expect(review.getByText('mainnet', { exact: true })).toBeVisible()
  await expect(review.getByText(rpc, { exact: true })).toBeVisible()
  await expect(confirm).toBeDisabled()
  await input.press('Enter')
  await input.fill('save')
  await expect(confirm).toBeDisabled()
  await input.press('Enter')
  await input.fill('SAVE')
  await expect(confirm).toBeEnabled()
  await cancel.click()
  await expect(review).toBeHidden()
  await save.click()
  await expect(input).toHaveValue('')
  await expect(confirm).toBeDisabled()
  expect(writes).toHaveLength(0)

  const held = Promise.withResolvers<Route>()
  await page.route('**/api/v1/settings', (route) => {
    if (settingsWrite(route.request())) held.resolve(route)
    else return route.continue()
  })
  await input.fill('SAVE')
  await confirm.evaluate((button: HTMLButtonElement) => {
    button.click()
    button.click()
  })
  const request = await held.promise
  await expect(confirm).toBeDisabled()
  await expect(cancel).toBeDisabled()
  await page.keyboard.press('Escape')
  await expect(review).toBeVisible()
  expect(writes).toHaveLength(1)
  const saved = waitForSave(page)
  await request.continue()
  expect((await saved).status()).toBe(200)
  await expect(review).toBeHidden()
  expect(writes).toEqual([{ filecoin: { network: 'mainnet', rpc_url: rpc } }])
})

test('a failed high-risk save allows one retry even with repeated pointer and keyboard input', async ({
  page,
  systemServer,
}) => {
  await signIn(page, new URL('/settings?tab=filecoin', systemServer.adminURL).href, 'Settings')
  await selectNetwork(page, 'Mainnet')
  await page.getByRole('button', { name: 'Save', exact: true }).click()
  const review = page.getByRole('alertdialog', { name: 'Save high-risk settings' })
  const confirm = review.getByRole('button', { name: 'Save settings' })
  await review.getByRole('textbox').fill('SAVE')
  const writes: Route[] = []
  await page.route('**/api/v1/settings', (route) => {
    if (settingsWrite(route.request())) writes.push(route)
    else return route.continue()
  })
  await confirm.dblclick()
  await expect(confirm).toBeDisabled()
  await expect.poll(() => writes.length).toBe(1)
  const first = writes[0]
  assert(first)
  await first.fulfill({ status: 500, json: { error: 'internal' } })
  await expect(review.getByText(/Could not save settings/)).toBeVisible()
  await expect(review.getByRole('textbox')).toBeFocused()
  await expect(confirm).toBeEnabled()
  await confirm.focus()
  await Promise.all([page.keyboard.press('Enter'), page.keyboard.press('Enter')])
  await expect(confirm).toBeDisabled()
  await expect.poll(() => writes.length).toBe(2)
  const retry = writes[1]
  assert(retry)
  expect(retry.request().postDataJSON()).toEqual(first.request().postDataJSON())
  const saved = waitForSave(page)
  await retry.continue()
  expect((await saved).status()).toBe(200)
  await expect(review).toBeHidden()
  expect(writes).toHaveLength(2)
})

test('switching back after another window saved only the matching network includes the linked RPC', async ({
  page,
  systemServer,
}) => {
  await page.clock.install()
  const url = new URL('/settings?tab=filecoin', systemServer.adminURL).href
  const loaded = page.waitForResponse('**/api/v1/settings')
  await signIn(page, url, 'Settings')
  const { defaults }: SettingsData = await (await loaded).json()
  const { mainnet, calibration } = defaults.filecoin_rpc_urls
  if (!mainnet || !calibration) throw new Error('Missing network RPC defaults')
  const save = page.getByRole('button', { name: 'Save', exact: true })
  const review = page.getByRole('alertdialog')
  const rpc = page.getByLabel('RPC URL', { exact: true })
  await selectNetwork(page, 'Mainnet')
  await selectNetwork(page, 'Calibration')
  await expect(save).toBeDisabled()
  await expect(rpc).toHaveValue(calibration)
  await selectNetwork(page, 'Mainnet')
  await save.click()
  await review.getByRole('textbox').fill('SAVE')

  const other = await page.context().newPage()
  await other.goto(url)
  await selectNetwork(other, 'Mainnet')
  await other.getByLabel('RPC URL', { exact: true }).fill('https://mainnet.example')
  await other.getByRole('button', { name: 'Save', exact: true }).click()
  await other.getByRole('alertdialog').getByRole('textbox').fill('SAVE')
  const changed = waitForSave(other)
  await other.getByRole('button', { name: 'Save settings' }).click()
  expect((await changed).status()).toBe(200)
  await other.close()
  await refreshSettings(page)
  await expect(review).toBeHidden()
  await expect(rpc).toHaveValue(mainnet)

  await selectNetwork(page, 'Calibration')
  await expect(rpc).toHaveValue(calibration)
  await save.click()
  await expect(review.getByRole('textbox')).toHaveValue('')
  await expect(review.getByText('https://mainnet.example', { exact: true })).toBeVisible()
  await expect(review.getByText(calibration, { exact: true })).toBeVisible()
  await review.getByRole('textbox').fill('SAVE')
  const saved = waitForSave(page)
  await review.getByRole('button', { name: 'Save settings' }).click()
  const response = await saved
  expect(response.status()).toBe(200)
  const filecoin = { network: 'calibration', rpc_url: calibration }
  expect(response.request().postDataJSON()).toEqual({ filecoin })
  const latest: SettingsData = await (await page.request.get(new URL('/api/v1/settings', url).href)).json()
  expect(latest.config.filecoin).toMatchObject(filecoin)
})

test('edits made during a save survive its response, including a return to the original value', async ({
  page,
  systemServer,
}) => {
  const held = Promise.withResolvers<Route>()
  await page.route('**/api/v1/settings', (route) => {
    if (settingsWrite(route.request())) held.resolve(route)
    else return route.continue()
  })
  await signIn(page, new URL('/settings', systemServer.adminURL).href, 'Settings')
  const read = page.getByLabel('Read stall timeout')
  const write = page.getByLabel('Write stall timeout')
  const save = page.getByRole('button', { name: 'Save', exact: true })
  await read.fill('30s')
  await save.click()
  const first = await held.promise
  await expect(save).toBeDisabled()
  await read.fill('1m0s')
  await write.fill('invalid')
  await expect(write).toHaveAttribute('aria-invalid', 'true')
  await first.continue()
  await page.unroute('**/api/v1/settings')
  await expect(save).toBeEnabled()
  await expect(read).toHaveValue('1m0s')
  await expect(write).toHaveValue('invalid')
  await expect(write).toHaveAttribute('aria-invalid', 'true')
  await write.fill('2m0s')
  const second = waitForSave(page)
  await save.click()
  const response = await second
  expect(response.request().postDataJSON()).toEqual({
    server: { read_stall_timeout: '1m0s', write_stall_timeout: '2m0s' },
  })
  expect(response.status()).toBe(200)
  await expect(save).toBeDisabled()
})

test('a late save respects newer conflicts and edits against a refreshed setting', async ({ page, systemServer }) => {
  await page.clock.install()
  const url = new URL('/settings', systemServer.adminURL).href
  const endpoint = new URL('/api/v1/settings', url).href
  await signIn(page, url, 'Settings')
  const read = page.getByLabel('Read stall timeout')
  const write = page.getByLabel('Write stall timeout')
  const save = page.getByRole('button', { name: 'Save', exact: true })
  await read.fill('30s')
  const first = Promise.withResolvers<Route>()
  await page.route(endpoint, (route) => first.resolve(route), { times: 1 })
  await save.click()
  const request = await first.promise
  const saved = await request.fetch()
  expect(saved.status()).toBe(200)
  await read.fill('35s')

  const other = await page.context().newPage()
  await other.goto(url)
  await expect(other.getByLabel('Read stall timeout')).toHaveValue('30s')
  await other.getByLabel('Read stall timeout').fill('45s')
  await other.getByLabel('Write stall timeout').fill('42s')
  const remote = waitForSave(other)
  await other.getByRole('button', { name: 'Save', exact: true }).click()
  expect((await remote).status()).toBe(200)
  await other.close()
  await refreshSettings(page)
  await expect(write).toHaveValue('42s')
  await write.fill('1m0s')

  const refresh = Promise.withResolvers<Route>()
  await page.route(endpoint, (route) => refresh.resolve(route), { times: 1 })
  await request.fulfill({ response: saved })
  const reload = await refresh.promise
  expect(reload.request().method()).toBe('GET')
  await expect(save).toBeDisabled()
  await reload.continue()
  await expect(page.getByText(/Settings changed while you were editing/)).toBeVisible()
  await expect(read).toHaveValue('35s')
  await expect(write).toHaveValue('1m0s')
  await save.click()
  const review = page.getByRole('alertdialog', { name: 'Save reviewed settings' })
  await expect(review.locator('dd')).toHaveText(['45s', '35s'])
  const second = waitForSave(page)
  await review.getByRole('button', { name: 'Save settings' }).click()
  const response = await second
  expect(response.request().postDataJSON()).toEqual({
    server: { read_stall_timeout: '35s', write_stall_timeout: '1m0s' },
  })
  expect(response.status()).toBe(200)
  await page.reload()
  await expect(read).toHaveValue('35s')
  await expect(write).toHaveValue('1m0s')
})

test('a failed read after a settings save preserves edits made during the request', async ({ page, systemServer }) => {
  await signIn(page, new URL('/settings', systemServer.adminURL).href, 'Settings')
  const read = page.getByLabel('Read stall timeout')
  const save = page.getByRole('button', { name: 'Save', exact: true })
  await read.fill('30s')
  const pending = Promise.withResolvers<Route>()
  await page.route('**/api/v1/settings', (route) => {
    if (settingsWrite(route.request())) pending.resolve(route)
    else return route.fulfill({ status: 503 })
  })
  await save.click()
  const request = await pending.promise
  await read.fill('1m0s')
  await request.continue()
  await expect(page.getByText('Could not load settings', { exact: true })).toBeVisible()
  await page.unroute('**/api/v1/settings')
  await page.getByRole('button', { name: 'Retry', exact: true }).click()
  await expect(read).toHaveValue('1m0s')
  await expect(save).toBeEnabled()
  await page.getByRole('button', { name: 'Discard', exact: true }).click()
  await expect(read).toHaveValue('30s')
})

async function holdChecks(page: Page, endpoint: string) {
  const requests: Request[] = []
  const aborted: Request[] = []
  await page.route(endpoint, (route) => {
    requests.push(route.request())
  })
  page.on('requestfailed', (request) => {
    if (requests.includes(request) && /abort|cancel/i.test(request.failure()?.errorText ?? '')) aborted.push(request)
  })
  return { requests, aborted }
}

test('draft validation cancels on edits, discard and navigation, and ignores identical input', async ({
  page,
  systemServer,
}) => {
  await page.clock.install()
  const { requests, aborted } = await holdChecks(page, '**/api/v1/settings/validate')
  await signIn(page, new URL('/settings', systemServer.adminURL).href, 'Settings')
  const region = page.getByLabel('Region', { exact: true })
  await region.fill('us-west-1')
  await expect.poll(() => requests.length).toBe(1)
  await region.fill('us-west-2')
  await expect.poll(() => aborted.length).toBe(1)
  await expect.poll(() => requests.length).toBe(2)
  await page.route('**/api/v1/settings', async (route) => {
    const response = await route.fetch()
    const data: SettingsData = await response.json()
    await route.fulfill({ response, json: { ...data, restart_required: true } })
  })
  await refreshSettings(page)
  await expect(page.getByText('Settings were saved. Restart SynapS3 to apply runtime changes.')).toBeVisible()
  await region.dispatchEvent('input')
  await page.clock.fastForward(1_000)
  await page.getByRole('button', { name: 'Discard' }).click()
  await expect.poll(() => aborted.length).toBe(2)
  expect(requests).toHaveLength(2)
  await region.fill('us-west-3')
  await expect.poll(() => requests.length).toBe(3)
  await page.getByRole('link', { name: 'Overview', exact: true }).click()
  await expect.poll(() => aborted.length).toBe(3)
})

test('clearing a number invalidates draft validation even when the other edits are unchanged', async ({
  page,
  systemServer,
}) => {
  await page.clock.install()
  await signIn(page, new URL('/settings?tab=filecoin', systemServer.adminURL).href, 'Settings')
  const timeout = page.getByLabel('Observability timeout', { exact: true })
  const concurrency = page.getByLabel('Observability concurrency', { exact: true })
  const original = await concurrency.inputValue()
  await timeout.fill('invalid')
  await expect(timeout).toHaveAttribute('aria-invalid', 'true')
  const { requests, aborted } = await holdChecks(page, '**/api/v1/settings/validate')
  await concurrency.clear()
  await expect(timeout).toHaveAttribute('aria-invalid', 'false')
  await page.clock.fastForward(500)
  expect(requests).toHaveLength(0)
  await concurrency.fill(original)
  await expect.poll(() => requests.length).toBe(1)
  await expect(timeout).toHaveAttribute('aria-invalid', 'false')
  await concurrency.clear()
  await expect.poll(() => aborted.length).toBe(1)
  await page.clock.fastForward(500)
  expect(requests).toHaveLength(1)
})

test('Filecoin preflight stops while a numeric input is empty and resumes only on request', async ({
  page,
  systemServer,
}) => {
  const { requests, aborted } = await holdChecks(page, '**/api/v1/filecoin/readiness/preflight')
  await signIn(page, new URL('/settings?tab=filecoin', systemServer.adminURL).href, 'Settings')
  const check = page.getByRole('button', { name: 'Check settings' })
  for (const label of ['Default replicas', 'Observability concurrency']) {
    const input = page.getByLabel(label, { exact: true })
    const original = await input.inputValue()
    const count = requests.length + 1
    await check.click()
    await expect.poll(() => requests.length).toBe(count)
    await input.clear()
    await expect.poll(() => aborted.length).toBe(count)
    await expect(page.getByText('Checking unsaved Filecoin settings…')).toBeHidden()
    await expect(check).toBeDisabled()
    await input.fill(original)
    await expect(check).toBeEnabled()
    expect(requests).toHaveLength(count)
  }
})

test('manual preflight follows only its Filecoin inputs and cancels on discard or navigation', async ({
  page,
  systemServer,
}) => {
  const { requests, aborted } = await holdChecks(page, '**/api/v1/filecoin/readiness/preflight')
  await signIn(page, new URL('/settings', systemServer.adminURL).href, 'Settings')
  const filecoin = page.getByRole('tab', { name: 'Filecoin' })
  await filecoin.click()
  const check = page.getByRole('button', { name: 'Check settings' })
  await check.click()
  await expect.poll(() => requests.length).toBe(1)
  await page.getByRole('tab', { name: 'S3 API' }).click()
  await page.getByLabel('Region', { exact: true }).fill('us-west-2')
  await page.getByLabel('Max buckets per user', { exact: true }).clear()
  await filecoin.click()
  await expect(check).toBeDisabled()
  expect(aborted).toHaveLength(0)
  expect(requests).toHaveLength(1)
  await page.getByLabel('RPC URL', { exact: true }).fill('https://custom.example')
  await expect.poll(() => aborted.length).toBe(1)
  await expect(check).toBeEnabled()
  await check.click()
  await expect.poll(() => requests.length).toBe(2)
  await page.getByRole('button', { name: 'Discard' }).click()
  await expect.poll(() => aborted.length).toBe(2)
  await check.click()
  await expect.poll(() => requests.length).toBe(3)
  await page.getByRole('link', { name: 'Overview', exact: true }).click()
  await expect.poll(() => aborted.length).toBe(3)
})

test('setup validates and saves an edited field while leaving environment-managed settings alone', async ({
  page,
  systemServer,
}) => {
  await page.route(
    '**/api/v1/settings',
    async (route) => {
      const response = await route.fetch()
      const data: SettingsData = await response.json()
      data.mode = 'setup'
      data.runtime_available = false
      data.config.s3.region = ''
      data.env_managed['s3.max_buckets_per_user'] = 'SYNAPS3_S3_MAX_BUCKETS_PER_USER'
      data.validation_errors = [{ field: 's3.region', message: 'must be non-empty' }]
      await route.fulfill({ response, json: data })
    },
    { times: 1 }
  )
  await signIn(page, new URL('/settings', systemServer.adminURL).href, 'Settings')
  await expect(page.getByText(/Setup mode is active/)).toBeVisible()
  await expect(page.getByLabel('Max buckets per user', { exact: true })).toBeDisabled()
  const region = page.getByLabel('Region', { exact: true })
  await expect(region).toHaveAttribute('aria-invalid', 'true')
  const validation = page.waitForResponse('**/api/v1/settings/validate')
  await region.fill('us-west-2')
  const patch = { s3: { region: 'us-west-2' } }
  expect((await validation).request().postDataJSON()).toEqual(patch)
  await expect(region).toHaveAttribute('aria-invalid', 'false')
  await page.getByRole('button', { name: 'Save', exact: true }).click()
  const saved = waitForSave(page)
  await page.getByRole('alertdialog').getByRole('button', { name: 'Save settings' }).click()
  const response = await saved
  expect(response.status()).toBe(200)
  expect(response.request().postDataJSON()).toEqual(patch)
  await expect(page.getByRole('alertdialog')).toBeHidden()
  await expect(region).toHaveValue('us-west-2')
})
