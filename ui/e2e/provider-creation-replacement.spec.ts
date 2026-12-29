import type { Page } from '@playwright/test'
import type { BucketDetail, ProviderReplacement } from '../src/api/client'
import { expect, test } from './fixtures'

async function createBucket(page: Page, adminURL: string, name: string) {
  await page.goto(adminURL)
  await page.getByLabel('Username').fill('admin')
  await page.getByLabel('Password').fill('system-test-admin-password')
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible()
  await page.getByRole('link', { name: 'Buckets', exact: true }).click()
  await page.getByRole('button', { name: 'Create bucket' }).first().click()
  const create = page.getByRole('dialog', { name: 'Create bucket' })
  await create.getByLabel('Bucket name').fill(name)
  await create.getByLabel('Owner').click()
  await page.getByRole('option', { name: 'SYSTEMTESTOWNER (User+)' }).click()
  await create.getByRole('button', { name: 'Create', exact: true }).click()
  await expect(page.getByRole('heading', { name })).toBeVisible()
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
