import type { Page, Route } from '@playwright/test'
import type {
  api,
  BucketDetail,
  ProviderReplacement,
  ReplacementProviderCandidate,
  WarmStoragePriceList,
} from '../src/api/client'
import { createOwnedBucket, expect, test } from './fixtures'

async function createBucket(page: Page, adminURL: string, name: string) {
  await createOwnedBucket(page, adminURL, name)
  const endpoint = new URL(`/api/v1/buckets/${name}`, page.url()).toString()
  let bucket: BucketDetail | undefined
  await expect
    .poll(async () => {
      bucket = (await (await page.request.get(endpoint)).json()) as BucketDetail
      return bucket.data_sets.some((row) => row.is_current && row.copy_index === 0 && row.status === 'ready')
    })
    .toBe(true)
  if (!bucket) throw new Error('Bucket response is missing')
  const baseline = bucket
  const source = baseline.data_sets.find((row) => row.is_current && row.copy_index === 0)
  if (!source) throw new Error('Replica is missing')
  return { baseline, source, endpoint }
}

const priceListURL = '**/api/v1/filecoin/warm-storage/price-list'

async function openReplacement(page: Page) {
  await page.getByRole('tab', { name: 'Storage', exact: true }).click()
  await page.getByRole('button', { name: 'Actions for Replica 1' }).click()
  await page.getByRole('menuitem', { name: 'Replace provider' }).click()
  const review = page.getByRole('alertdialog', { name: 'Replace provider' })
  const confirmation = review.getByRole('textbox', { name: /Type to confirm/ })
  const replace = review.getByRole('button', { name: 'Replace provider' })
  return { review, confirmation, replace }
}

test('Storage shows a fee warning only when the retirement retry carries one', async ({ page, systemServer }) => {
  const { baseline, source, endpoint } = await createBucket(page, systemServer.adminURL, 'retirement-retry-e2e')
  const warning = 'Retrying may charge your wallet a transaction fee.'
  const replacement: ProviderReplacement = {
    id: 1,
    bucket_name: baseline.name,
    copy_index: source.copy_index,
    status: 'cleanup_attention',
    retirement_attention: true,
    retryable: true,
    retry_task_id: 201,
    selection_mode: 'manual',
    source: {
      id: 901,
      generation: 1,
      is_current: false,
      status: 'draining',
      provider_id: '900',
      data_set_id: '9001',
      termination: null,
      tx_hash: null,
      confirmed_tx_hash: null,
    },
    target: { ...source, data_set_id: source.data_set_id ?? null, termination: null },
    items_total: 0,
    items_copied: 0,
    progress: {
      scope: 'provider_replacement',
      phase: 'none',
      seeding_complete: true,
      items_total: 0,
      items_processed: 0,
      items_copied: 0,
      items_no_longer_needed: 0,
      items_pending: 0,
      items_active: 0,
      items_attention: 0,
      items_retrying: 0,
      items_waiting_source: 0,
      items_failed: 0,
    },
    last_error: null,
    termination_epoch: null,
    created_at: baseline.created_at,
    updated_at: baseline.updated_at,
  }
  await page.route(endpoint, (route) => route.fulfill({ json: { ...baseline, replacements: [replacement] } }))
  for (const message of [warning, '', undefined]) {
    replacement.retry_warning = message
    await page.reload()
    await page.getByRole('tab', { name: 'Storage', exact: true }).click()
    const storage = page.getByRole('tabpanel', { name: 'Storage', exact: true })
    const retry = storage.getByRole('button', { name: 'Retry', exact: true })
    await expect(retry).toBeVisible()
    await expect(retry).toHaveAccessibleDescription(message ?? '')
    if (message) await expect(storage.getByText(warning, { exact: true })).toBeVisible()
    else await expect(storage.getByText(warning, { exact: true })).toHaveCount(0)
  }
})

test('provider replacement renders mocked setup eligibility and confirmations', async ({ page, systemServer }) => {
  const { baseline, source, endpoint } = await createBucket(page, systemServer.adminURL, 'creation-replacement-e2e')

  for (const state of [
    'unsent',
    'rejected',
    'unknown',
    'ready',
    'ready-with-refused-target',
    'unsent-with-refused-target',
  ] as const) {
    const ready = state === 'ready' || state === 'ready-with-refused-target'
    const abandonedTarget = state.endsWith('with-refused-target')
    const setupError = state === 'rejected' ? 'Storage provider rejected setup. Choose another provider.' : undefined
    const response: BucketDetail = {
      ...baseline,
      data_sets: baseline.data_sets.map((row) =>
        row.id !== source.id
          ? row
          : {
              ...row,
              status: ready ? 'ready' : 'pending',
              data_set_id: ready ? row.data_set_id : undefined,
              client_data_set_id: state.startsWith('unsent') ? undefined : (row.client_data_set_id ?? '909'),
              replacement_has_late_service_risk: state === 'rejected' || abandonedTarget,
              replaceable: state !== 'unknown',
              replacement_blocked_reason: state === 'unknown' ? 'replacement_source_outcome_unknown' : undefined,
              setup_error: setupError,
            }
      ),
    }
    await page.route(endpoint, (route) => route.fulfill({ json: response }))
    await page.reload()
    await page.getByRole('tab', { name: 'Storage', exact: true }).click()
    const details = page.getByRole('tabpanel', { name: 'Storage', exact: true })
    const actions = details.getByRole('button', { name: 'Actions for Replica 1', exact: true })
    if (state === 'unknown') {
      await expect(actions).toHaveCount(0)
      await expect(details.getByText('Check the storage setup task before replacing this provider.')).toBeVisible()
    } else {
      if (setupError) await expect(details.getByText(setupError, { exact: true })).toBeVisible()
      await actions.click()
      await page.getByRole('menuitem', { name: 'Replace provider', exact: true }).click()
      const confirmation = page.getByRole('alertdialog', { name: 'Replace provider' })
      const oldCharges = confirmation.getByText('You keep paying the old provider until its service ends.')
      const walletFee = confirmation.getByText(
        /may automatically send the transaction from your wallet\. You pay the transaction fee\./
      )
      await expect(confirmation.getByText(/Setup may wait for funds or FWSS approval/)).toBeVisible()
      await expect(
        confirmation.getByText(/Charges for the new provider start when its data set is created/)
      ).toBeVisible()
      if (ready) {
        await expect(confirmation.getByText('Data to copy', { exact: true })).toBeVisible()
        await expect(oldCharges).toBeVisible()
        await expect(walletFee).toBeVisible()
      } else {
        await expect(confirmation.getByText('Data to copy', { exact: true })).toHaveCount(0)
        await expect(oldCharges).toHaveCount(0)
        await expect(walletFee).toHaveCount(0)
        await expect(confirmation.getByText(/New uploads that need this replica wait/)).toBeVisible()
      }
      await expect(confirmation.getByText(/An earlier request may still create a paid data set/)).toHaveCount(
        state === 'rejected' || abandonedTarget ? 1 : 0
      )
      await confirmation.getByRole('button', { name: 'Cancel' }).click()
      await expect(confirmation).toBeHidden()
    }
    await page.unroute(endpoint)
  }
})

test('manual replacement retries the chosen provider with the reviewed price and the same request ID', async ({
  page,
  systemServer,
}) => {
  const { source, endpoint } = await createBucket(page, systemServer.adminURL, 'manual-replacement')
  const replacementURL = `${endpoint}/data-sets/${source.id}/replacement`
  const prices = page.waitForResponse(priceListURL)
  const { review, confirmation, replace } = await openReplacement(page)
  const { fingerprint }: WarmStoragePriceList = await (await prices).json()
  const providers = page.waitForResponse(`${replacementURL}/providers`)
  await review.getByRole('combobox', { name: 'New provider' }).click()
  await page.getByRole('option', { name: 'Choose a provider' }).click()
  const choices: { providers: ReplacementProviderCandidate[] } = await (await providers).json()
  const target = choices.providers.find((candidate) => candidate.manual_selectable)
  if (!target) throw new Error('Missing an eligible provider')
  await review.getByRole('combobox', { name: 'Provider to review' }).click()
  await page.getByRole('button', { name: new RegExp(`^System provider ${target.provider_id}\\b`) }).click()
  await review.getByRole('button', { name: 'Select this provider' }).click()
  await confirmation.fill('replace')
  await page.route(replacementURL, (route) => route.fulfill({ status: 503, json: { error: 'unavailable' } }), {
    times: 1,
  })
  const failed = page.waitForResponse(replacementURL)
  await replace.click()
  const first: Parameters<typeof api.startProviderReplacement>[2] = (await failed).request().postDataJSON()
  expect(first).toEqual({
    mode: 'manual',
    provider_id: target.provider_id,
    price_list_fingerprint: fingerprint,
    client_request_id: expect.stringMatching(/^\S{1,128}$/),
  })
  await expect(review.getByText(/Filecoin storage is unavailable/)).toBeVisible()
  const retried = page.waitForResponse(replacementURL)
  await replace.click()
  const response = await retried
  expect(response.request().method()).toBe('POST')
  expect(response.request().postDataJSON()).toEqual(first)
  expect(response.status()).toBe(201)
  expect(await response.json()).toMatchObject({
    selection_mode: 'manual',
    source: { id: source.id },
    target: { provider_id: target.provider_id },
  })
  await expect(review).toBeHidden()
})

for (const action of ['dismiss', 'navigate back and forward']) {
  test(`a pending provider replacement cannot be submitted again after trying to ${action}`, async ({
    page,
    systemServer,
  }) => {
    const { source, endpoint } = await createBucket(page, systemServer.adminURL, 'pending-replacement')
    const replacementURL = `${endpoint}/data-sets/${source.id}/replacement`
    const pending = Promise.withResolvers<Route>()
    await page.route(replacementURL, (route) => pending.resolve(route), { times: 1 })
    let attempts = 0
    page.on('request', (request) => {
      if (request.url() === replacementURL) attempts++
    })
    const { review, confirmation, replace } = await openReplacement(page)
    await confirmation.fill('replace')
    await expect(replace).toBeEnabled()
    await replace.evaluate((button: HTMLButtonElement) => {
      button.click()
      button.click()
    })
    const route = await pending.promise
    if (action === 'dismiss') {
      const cancel = review.getByRole('button', { name: 'Cancel' })
      await expect(cancel).toBeDisabled()
      await cancel.click({ force: true })
      await page.keyboard.press('Escape')
      await page.mouse.click(2, 2)
      await expect(review).toBeVisible()
      await expect(replace).toBeDisabled()
      await replace.click({ force: true })
    } else {
      await page.goBack()
      await expect(review).toBeHidden()
      await page.goForward()
      await page.getByRole('button', { name: 'Actions for Replica 1' }).click()
      const reopen = page.getByRole('menuitem', { name: 'Replace provider' })
      await expect(reopen).toBeDisabled()
      await reopen.click({ force: true })
      await expect(review).toBeHidden()
      await page.keyboard.press('Escape')
    }
    const result = page.waitForResponse(replacementURL)
    await route.continue()
    const response = await result
    expect(response.status()).toBe(201)
    const replacement: ProviderReplacement = await response.json()
    expect(replacement.selection_mode).toBe('automatic')
    expect(response.request().postDataJSON()).not.toHaveProperty('provider_id')
    await expect(review).toBeHidden()
    await expect(
      page.getByText(`System provider ${replacement.target.provider_id}`, { exact: true }).first()
    ).toBeVisible()
    expect(attempts).toBe(1)
  })
}

test('a changed price list requires a new review and a fresh replacement ID', async ({ page, systemServer }) => {
  const { source, endpoint } = await createBucket(page, systemServer.adminURL, 'price-review-e2e')
  const replacementURL = `${endpoint}/data-sets/${source.id}/replacement`
  const original = 'a'.repeat(64)
  await page.route(
    priceListURL,
    async (route) => {
      const response = await route.fetch()
      const prices: WarmStoragePriceList = await response.json()
      prices.fingerprint = original
      prices.rates.storage_per_tib_per_month = '1000000000000000000'
      await route.fulfill({ response, json: prices })
    },
    { times: 1 }
  )
  let attempts = 0
  page.on('request', (request) => {
    if (request.url() === replacementURL) attempts++
  })
  const { review, confirmation, replace } = await openReplacement(page)
  const submit = async (fingerprint: string, status: number) => {
    await confirmation.fill('replace')
    const result = page.waitForResponse(replacementURL)
    await replace.click()
    const response = await result
    expect(response.request().method()).toBe('POST')
    const request: Parameters<typeof api.startProviderReplacement>[2] = response.request().postDataJSON()
    expect(request).toEqual({
      mode: 'automatic',
      client_request_id: expect.stringMatching(/^\S{1,128}$/),
      price_list_fingerprint: fingerprint,
    })
    expect(response.status()).toBe(status)
    if (status === 409) expect(await response.json()).toMatchObject({ code: 'price_list_changed' })
    return request.client_request_id
  }
  await expect(review.getByText(/Storage rate: 1 USDFC/)).toBeVisible()
  const pending = Promise.withResolvers<Route>()
  await page.route(priceListURL, (route) => pending.resolve(route), { times: 1 })
  const firstID = await submit(original, 409)
  const priceRequest = await pending.promise
  await expect(confirmation).toHaveValue('')
  await confirmation.fill('replace')
  await expect(replace).toBeDisabled()
  const refresh = page.waitForResponse(priceListURL)
  await priceRequest.continue()
  const updated: WarmStoragePriceList = await (await refresh).json()
  expect(updated.fingerprint).toMatch(/^[0-9a-f]{64}$/)
  expect(updated.fingerprint).not.toBe(original)
  await expect(review.getByText(/Storage rate: < 0\.00000001 USDFC/)).toBeVisible()
  await expect(confirmation).toHaveValue('')
  await expect(replace).toBeDisabled()
  expect(attempts).toBe(1)
  const secondID = await submit(updated.fingerprint, 201)
  expect(secondID).not.toBe(firstID)
  await expect(review).toBeHidden()
  expect(attempts).toBe(2)
})
