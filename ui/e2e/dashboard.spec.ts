import { Buffer } from 'node:buffer'
import type { Page, Request } from '@playwright/test'
import type {
  BucketDetail,
  ObservabilityProviderObservation,
  ReplacementProviderCandidate,
  TaskItem,
} from '../src/api/client'
import { expect, test } from './fixtures'

test.describe.configure({ mode: 'serial' })

test('a stopped batch shows its identity and offers Retry instead of a release', async ({ page, systemServer }) => {
  const transaction = `0x${'12'.repeat(32)}`
  const task: TaskItem = {
    id: 9001,
    type: 'storage_commit',
    operation: 'Commit batch',
    status: 'failed',
    presentation_status: 'failed',
    retryable: true,
    retry_task_id: 9001,
    retry_of_task_id: null,
    acknowledgeable: false,
    retry_count: 0,
    max_attempts: null,
    available_at: '2026-10-01T00:00:00Z',
    created_at: '2026-10-01T00:00:00Z',
    updated_at: '2026-10-01T00:00:00Z',
    last_error: 'Storage confirmation failed',
    storage_confirmation: {
      request_id: 'request-1',
      reason_code: 'submission_mismatch',
      provider_id: '32',
      data_set_id: '39911',
      piece_count: 2,
      piece_cids: ['bafy-piece-1', 'bafy-piece-2'],
      tx_hash: transaction,
      confirmed_tx_hash: null,
      submitted_at: '2026-10-01T00:00:00Z',
      attention_at: '2026-10-01T00:00:01Z',
    },
  }
  let retries = 0
  await page.route('**/api/v1/tasks?*', (route) => route.fulfill({ json: { tasks: [task] } }))
  await page.route('**/api/v1/tasks/9001/retry', async (route) => {
    expect(route.request().method()).toBe('POST')
    expect(route.request().postData()).toBeNull()
    retries++
    task.retryable = false
    task.retry_task_id = null
    task.superseded_at = '2026-10-01T00:00:02Z'
    await route.fulfill({ status: 202, json: { task_id: 9002 } })
  })
  await page.goto(systemServer.adminURL)
  await page.getByLabel('Username').fill('admin')
  await page.getByLabel('Password').fill('system-test-admin-password')
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible()
  await page.getByRole('link', { name: 'Tasks', exact: true }).click()
  await expect(page.getByText('Storage confirmation failed', { exact: true })).toBeVisible()
  await expect(page.getByText('Confirmation does not match')).toBeVisible()
  await page.getByText('Batch details', { exact: true }).click()
  await expect(page.getByRole('link', { name: 'Registry 32', exact: true })).toBeVisible()
  for (const identity of [
    'Data set: 39911',
    'Piece CID: bafy-piece-1',
    'Piece CID: bafy-piece-2',
    `Submitted transaction: ${transaction}`,
  ]) {
    await expect(page.getByRole('note', { name: identity, exact: true })).toBeVisible()
  }
  await expect(page.getByRole('button', { name: 'Release', exact: true })).toHaveCount(0)
  await expect(page.getByRole('button', { name: 'Acknowledge', exact: true })).toHaveCount(0)
  await page.getByRole('button', { name: 'Retry', exact: true }).click()
  await expect(page.getByRole('button', { name: 'Retry', exact: true })).toHaveCount(0)
  await expect(page.getByText('Storage confirmation failed', { exact: true })).toBeVisible()
  expect(retries).toBe(1)
})

type AuthRefreshTestState = {
  requests: number
  completed: number
  aborted: number
  offsetMs: number
}

function readAuthRefreshTestState(page: Page) {
  return page.evaluate(
    () => (window as typeof window & { authRefreshTestState: AuthRefreshTestState }).authRefreshTestState
  )
}

test('bucket creation waits for the encryption default and lets the user retry', async ({ page, systemServer }) => {
  const settings = '**/api/v1/settings'
  await page.route(settings, (route) => route.fulfill({ status: 502, json: { error: 'upstream connection failed' } }))
  await page.goto(systemServer.adminURL)
  await page.getByLabel('Username').fill('admin')
  await page.getByLabel('Password').fill('system-test-admin-password')
  await page.getByRole('button', { name: 'Sign in' }).click()
  await page.getByRole('link', { name: 'Buckets', exact: true }).click()
  await page.getByRole('button', { name: 'Create bucket' }).first().click()
  const dialog = page.getByRole('dialog', { name: 'Create bucket' })
  await expect(dialog.getByText('Could not load the default encryption setting.')).toBeVisible()
  await expect(dialog.getByText(/upstream connection failed|502/)).toHaveCount(0)
  await expect(dialog.getByLabel('Encrypt objects')).toBeDisabled()
  const create = dialog.getByRole('button', { name: 'Create', exact: true })
  await expect(create).toBeDisabled()

  await page.unroute(settings)
  await dialog.getByRole('button', { name: 'Retry' }).click()
  await expect(dialog.getByLabel('Encrypt objects')).toBeEnabled()
  await expect(create).toBeEnabled()
})

test('admin dashboard manages and observes a stored object', async ({ page, systemServer }) => {
  await page.goto(systemServer.adminURL)
  await expect(page.getByRole('heading', { name: 'SynapS3 Admin' })).toBeVisible()
  await page.getByLabel('Username').fill('admin')
  await page.getByLabel('Password').fill('system-test-admin-password')
  const rememberLogin = page.getByRole('checkbox', { name: 'Keep me signed in' })
  await expect(rememberLogin).not.toBeChecked()
  await expect(page.getByText('Use only on a trusted device.')).toBeVisible()
  await rememberLogin.click()
  await expect(rememberLogin).toBeChecked()
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible()
  const adminSessionCookie = (await page.context().cookies(systemServer.adminURL)).find(
    (cookie) => cookie.name === 'synaps3_admin_session'
  )
  expect(adminSessionCookie).toBeDefined()
  expect(adminSessionCookie?.expires ?? 0).toBeGreaterThan(Math.floor(Date.now() / 1000) + 29 * 24 * 60 * 60)
  await expect(page.getByText('Setup required')).toHaveCount(0)
  for (const navigation of ['Overview', 'Buckets', 'Storage', 'Batches', 'Tasks', 'Wallet', 'S3 users', 'Settings']) {
    await expect(page.getByRole('link', { name: navigation, exact: true })).toBeVisible()
  }

  await page.getByRole('link', { name: 'Buckets', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'Buckets' })).toBeVisible()
  await page.getByRole('button', { name: 'Create bucket' }).first().click()
  const createDialog = page.getByRole('dialog', { name: 'Create bucket' })
  await createDialog.getByLabel('Bucket name').fill('dashboard-e2e')
  await expect(createDialog.getByLabel('Provider preference')).toHaveText('Distribution first')
  await createDialog.getByLabel('Provider preference').click()
  await page.getByRole('option', { name: 'Speed first' }).click()
  await createDialog.getByLabel('Owner').click()
  await page.getByRole('option', { name: 'SYSTEMTESTOWNER (User+)' }).click()
  await expect(createDialog.getByText('Objects sent to Filecoin will be public')).toBeVisible()
  await createDialog.getByLabel('Encrypt objects').click()
  await expect(createDialog.getByText('Objects sent to Filecoin will be public')).toHaveCount(0)
  await createDialog.getByRole('button', { name: 'Create', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'dashboard-e2e' })).toBeVisible()
  const savedBucket = await page.request.get(new URL('/api/v1/buckets/dashboard-e2e', page.url()).toString())
  expect(await savedBucket.json()).toMatchObject({ provider_selection_strategy: 'speed', encrypted: true })

  await page.getByRole('button', { name: 'Upload files', exact: true }).first().click()
  const uploadDialog = page.getByRole('dialog', { name: 'Upload files' })
  await uploadDialog.getByLabel('Files').setInputFiles({
    name: 'dashboard.bin',
    mimeType: 'application/octet-stream',
    buffer: Buffer.alloc(132_000, 's'),
  })
  await uploadDialog.getByRole('button', { name: 'Upload', exact: true }).click()
  await expect(uploadDialog.getByText('Uploaded', { exact: true })).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(uploadDialog).toBeHidden()

  const objectRow = page.getByRole('row').filter({ hasText: 'dashboard.bin' })
  await expect(objectRow).toBeVisible()
  const requestCounts = { bucket: 0, provenance: 0 }
  const countStorageRequests = (request: Request) => {
    const path = new URL(request.url()).pathname
    if (path === '/api/v1/buckets/dashboard-e2e') requestCounts.bucket++
    if (path === '/api/v1/buckets/dashboard-e2e/objects/provenance') requestCounts.provenance++
  }
  page.on('request', countStorageRequests)
  await objectRow.getByRole('button', { name: 'Actions for dashboard.bin' }).click()
  await page.getByRole('menuitem', { name: 'Provenance' }).click()
  const provenance = page.getByRole('dialog', { name: 'Storage provenance' })
  await expect(provenance.getByText('3 / 3', { exact: true })).toBeVisible({ timeout: 30_000 })
  await expect(provenance.getByText('Stored', { exact: true })).toHaveCount(3)
  page.off('request', countStorageRequests)
  expect(requestCounts.bucket).toBeLessThan(100)
  expect(requestCounts.provenance).toBeLessThan(100)
  await provenance.getByRole('button', { name: 'Close' }).click()
  await expect(provenance).toBeHidden()
  await page.getByRole('button', { name: 'Refresh', exact: true }).click()
  await expect(objectRow.getByText('Filecoin', { exact: true })).toBeVisible()

  await page.getByRole('tab', { name: 'Storage' }).click()
  const dataSetRows = page.getByRole('row').filter({ hasText: 'Replica 1' })
  const currentBucketResponse = await page.request.get(new URL('/api/v1/buckets/dashboard-e2e', page.url()).toString())
  const currentBucket = (await currentBucketResponse.json()) as BucketDetail
  const source = currentBucket.data_sets.find((dataSet) => dataSet.is_current && dataSet.copy_index === 0)
  if (!source) throw new Error('Replica 1 is missing')
  const candidatesResponse = await page.request.get(
    new URL(`/api/v1/buckets/dashboard-e2e/data-sets/${source.id}/replacement/providers`, page.url()).toString()
  )
  const candidates = (await candidatesResponse.json()) as { providers: ReplacementProviderCandidate[] }
  const target = candidates.providers.find((candidate) => candidate.manual_selectable)
  const otherTarget = candidates.providers.find(
    (candidate) => !candidate.manual_selectable && candidate.upload_speed_testable
  )
  if (!target || !otherTarget) throw new Error('Replacement choices are missing')
  await dataSetRows.first().getByRole('button', { name: 'Actions for Replica 1' }).click()
  await page.getByRole('menuitem', { name: 'Replace provider' }).click()
  const replacement = page.getByRole('alertdialog', { name: 'Replace provider' })
  await replacement.getByRole('combobox', { name: 'New provider' }).click()
  await page.getByRole('option', { name: 'Choose a provider' }).click()
  const providerPicker = replacement.locator('#replacement-provider')
  await providerPicker.click()
  await page.getByRole('button', { name: new RegExp(`System provider ${target.provider_id}`) }).click()
  await replacement.getByRole('button', { name: 'Select this provider' }).click()
  await expect(replacement.getByText(/Storage rate:/)).toBeVisible()
  const confirmation = replacement.getByRole('textbox', { name: /Type to confirm/ })
  await confirmation.fill('replace')
  await expect(replacement.getByRole('button', { name: 'Replace provider' })).toBeEnabled()
  const refreshURL = `**/api/v1/observability/providers/${target.provider_id}/refresh`
  await page.route(refreshURL, (route) => route.fulfill({ status: 503, body: '{"error":"unavailable"}' }))
  await replacement.getByRole('button', { name: 'Check now' }).click()
  await expect(replacement.getByText('Could not check this provider. Try again.')).toBeVisible()
  await page.unroute(refreshURL)
  await providerPicker.click()
  await page.getByRole('button', { name: new RegExp(`System provider ${otherTarget.provider_id}`) }).click()
  await expect(providerPicker).toHaveText('Review a provider')
  await expect(confirmation).toHaveValue('')
  await expect(replacement.getByText('Could not check this provider. Try again.')).toHaveCount(0)
  await expect(replacement.getByRole('button', { name: 'Replace provider' })).toBeDisabled()
  await expect(replacement.getByRole('button', { name: 'Test upload speed', exact: true })).toBeEnabled()
  await replacement.getByRole('button', { name: 'Cancel' }).click()
  await expect(replacement).toBeHidden()

  await page.getByRole('tab', { name: 'Objects' }).click()
  await page.getByRole('button', { name: 'Upload files', exact: true }).click()
  await uploadDialog.getByLabel('Files').setInputFiles({
    name: 'dashboard.bin',
    mimeType: 'application/octet-stream',
    buffer: Buffer.alloc(132_000, 't'),
  })
  await uploadDialog.getByRole('button', { name: 'Upload', exact: true }).click()
  await expect(uploadDialog.getByText('Uploaded', { exact: true })).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(uploadDialog).toBeHidden()

  await objectRow.getByRole('button', { name: 'Actions for dashboard.bin' }).click()
  await page.getByRole('menuitem', { name: 'Versions' }).click()
  const versionsDialog = page.getByRole('dialog', { name: 'Object versions' })
  await expect(versionsDialog.locator('tbody tr')).toHaveCount(2)
  const currentVersionAction = versionsDialog
    .getByRole('row')
    .filter({ hasText: 'Current' })
    .getByRole('button', { name: /Actions for/ })
  await currentVersionAction.click()
  await expect(page.getByRole('menuitem', { name: 'Restore as new version' })).toHaveCount(0)
  await page.keyboard.press('Escape')

  const sourceVersionAction = versionsDialog
    .locator('tbody tr')
    .nth(1)
    .getByRole('button', { name: /Actions for/ })
  const sourceVersionActionName = await sourceVersionAction.getAttribute('aria-label')
  expect(sourceVersionActionName).toBeTruthy()
  await sourceVersionAction.click()
  await page.getByRole('menuitem', { name: 'Restore as new version' }).click()
  const restoreDialog = page.getByRole('dialog', { name: 'Restore as new version' })
  await expect(restoreDialog.getByText('Current version', { exact: true })).toBeVisible()
  await restoreDialog.getByRole('button', { name: 'Restore as new version' }).click()
  await expect(restoreDialog).toBeHidden()
  await expect(versionsDialog.locator('tbody tr')).toHaveCount(3)
  await expect(versionsDialog.getByRole('row').filter({ hasText: 'Current' })).toHaveCount(1)
  const retainedSourceAction = versionsDialog.getByRole('button', { name: sourceVersionActionName ?? '' })
  await expect(retainedSourceAction).toBeVisible()

  await retainedSourceAction.click()
  await page.getByRole('menuitem', { name: 'Restore as new version' }).click()
  await restoreDialog.getByRole('button', { name: 'Restore as new version' }).click()
  await expect(
    restoreDialog.getByText('This version already matches the current object. No new version was created.')
  ).toBeVisible()
  await expect(restoreDialog.getByRole('button', { name: 'Restore as new version' })).toBeDisabled()
  await restoreDialog.getByRole('button', { name: 'Cancel' }).click()
  await expect(restoreDialog).toBeHidden()
  await expect(versionsDialog.locator('tbody tr')).toHaveCount(3)
  await page.keyboard.press('Escape')
  await expect(versionsDialog).toBeHidden()

  await page.getByRole('link', { name: 'Storage', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'Storage', exact: true })).toBeVisible()
  await page.getByRole('tab', { name: 'Providers' }).click()
  for (const providerID of ['101', '102', '103']) {
    await expect(page.getByRole('row').filter({ hasText: providerID })).toBeVisible()
  }

  const pages = [
    { link: 'Overview', heading: 'Overview' },
    { link: 'Buckets', heading: 'Buckets' },
    { link: 'Tasks', heading: 'Tasks' },
    { link: 'Wallet', heading: 'Wallet' },
    { link: 'S3 users', heading: 'S3 users' },
    { link: 'Settings', heading: 'Settings' },
  ]
  for (const target of pages) {
    await page.getByRole('link', { name: target.link, exact: true }).click()
    await expect(page.getByRole('heading', { name: target.heading })).toBeVisible()
  }

  await page.getByRole('link', { name: 'Wallet', exact: true }).click()
  await expect(page.getByText('FWSS approval is sufficient.')).toBeVisible()
  await expect(page.getByRole('button', { name: 'Approve FWSS' })).toHaveCount(0)
})

test('provider details keep FWSS collection times independent and preserve the declared location', async ({
  page,
  systemServer,
}) => {
  const declaredLocation = 'C=US;ST=Texas;L=Austin;OU=Operations'
  const olderCollection = new Date(Date.now() - 7.5 * 86_400_000).toISOString()
  let endorsedCheckedAt: string | undefined = olderCollection
  await page.route('**/api/v1/observability/providers**', async (route) => {
    if (new URL(route.request().url()).pathname !== '/api/v1/observability/providers') return route.continue()
    const response = await route.fetch()
    const body = (await response.json()) as { items: ObservabilityProviderObservation[] }
    const profile = body.items.find((item) => item.facts.provider_id === '101')?.provider_profile
    if (!profile) throw new Error('System provider 101 has no profile')
    profile.approved = false
    profile.approved_checked_at = new Date(Date.now() - 150_000).toISOString()
    profile.endorsed = true
    profile.endorsed_checked_at = endorsedCheckedAt
    profile.registry_snapshot.pdp_offering = {
      min_piece_size_bytes: '127',
      max_piece_size_bytes: '1065353216',
      storage_price_per_tib_per_day: '0',
      min_proving_period_epochs: '2880',
      location: declaredLocation,
      payment_token_address: '0x0000000000000000000000000000000000000000',
      ipni_piece: false,
      ipni_ipfs: false,
      ipni_peer_id: '',
      extra_capabilities_hex: {},
    }
    await route.fulfill({ response, json: body })
  })

  await page.goto(systemServer.adminURL)
  await page.getByLabel('Username').fill('admin')
  await page.getByLabel('Password').fill('system-test-admin-password')
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(page.getByRole('heading', { name: 'Overview', exact: true })).toBeVisible()

  for (const collectionTime of [olderCollection, undefined]) {
    endorsedCheckedAt = collectionTime
    await page.goto(new URL('/storage-topology?tab=providers', systemServer.adminURL).toString())
    const providerRow = page.getByRole('row').filter({ hasText: 'Registry 101' })
    await providerRow.getByRole('button', { name: 'Details for System provider 101' }).click()
    const details = page.getByRole('dialog', { name: 'System provider 101' })
    const fwss = details.getByText('FWSS', { exact: true }).locator('..')
    const approved = fwss.getByText(/^Approved: No/)
    await expect(approved).toBeVisible()
    await expect(approved).toContainText(/Checked \d+m ago/)
    if (collectionTime) {
      const endorsed = fwss.getByText(/^Endorsed: Yes/)
      await expect(endorsed).toBeVisible()
      await expect(endorsed).toContainText('Checked 7d ago')
    } else {
      await expect(fwss.getByText('Endorsed: Unknown', { exact: true })).toBeVisible()
      await expect(fwss.getByText('Checked 7d ago', { exact: true })).toHaveCount(0)
    }
    const location = details.getByText('Declared location', { exact: true }).locator('..')
    await expect(location).toContainText('Austin, Texas, US')
    await details.getByRole('button', { name: 'Registry details', exact: true }).click()
    await expect(details.getByText(declaredLocation, { exact: true })).toBeVisible()
  }
  await page.unrouteAll({ behavior: 'wait' })
})

test('upload speed controls remain visible with keyboard reasons and use refreshed server eligibility', async ({
  page,
  systemServer,
}) => {
  const reason = 'Health information is out of date. Refresh this provider.'
  let eligible = false
  let testing = false
  let submitted = 0
  await page.route('**/api/v1/observability/providers**', async (route) => {
    if (
      route.request().method() !== 'GET' ||
      new URL(route.request().url()).pathname !== '/api/v1/observability/providers'
    ) {
      return route.continue()
    }
    const response = await route.fetch()
    const body = (await response.json()) as { items: ObservabilityProviderObservation[] }
    const provider = body.items.find((item) => item.facts.provider_id === '101')
    if (!provider) throw new Error('System provider 101 is missing')
    provider.upload_speed_testable = eligible && !testing
    provider.upload_speed_unavailable_reason = testing ? 'A test is already running.' : eligible ? undefined : reason
    provider.upload_speed_test = testing ? { state: 'testing', sample_bytes: 32 << 20 } : undefined
    await route.fulfill({ response, json: body })
  })
  await page.route('**/api/v1/observability/providers/101/refresh', (route) => {
    eligible = true
    return route.fulfill({
      json: {
        provider_id: '101',
        profile_result: { success: true, attempted_at: new Date().toISOString() },
        health_result: { success: true, attempted_at: new Date().toISOString() },
      },
    })
  })
  await page.route('**/api/v1/observability/providers/101/upload-speed-test', (route) => {
    expect(route.request().method()).toBe('POST')
    submitted++
    testing = true
    return route.fulfill({ status: 202, json: { task_id: 9901, state: 'testing' } })
  })
  await page.goto(systemServer.adminURL)
  await page.getByLabel('Username').fill('admin')
  await page.getByLabel('Password').fill('system-test-admin-password')
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(page.getByRole('heading', { name: 'Overview', exact: true })).toBeVisible()
  await page.goto(new URL('/storage-topology?tab=providers', systemServer.adminURL).toString())
  const providerRow = page.getByRole('row').filter({ hasText: 'Registry 101' })
  const action = providerRow.getByRole('button', { name: 'Test upload speed for System provider 101', exact: true })
  await expect(action).toBeVisible()
  await expect(action).toBeDisabled()
  const availability = providerRow.getByRole('group', { name: 'Upload speed test unavailable for System provider 101' })
  await availability.focus()
  await expect(availability).toBeFocused()
  await expect(page.getByRole('tooltip')).toContainText(reason)
  await page.keyboard.press('Escape')
  await providerRow.getByRole('button', { name: 'Details for System provider 101' }).click()
  const details = page.getByRole('dialog', { name: 'System provider 101' })
  const detailAction = details.getByRole('button', { name: 'Test upload speed', exact: true })
  await expect(detailAction).toBeDisabled()
  await expect(detailAction).toHaveAccessibleDescription(reason)
  await details.getByRole('button', { name: 'Check now', exact: true }).click()
  await expect(detailAction).toBeEnabled()
  await detailAction.click()
  await expect(details.getByRole('button', { name: 'Testing upload speed…', exact: true })).toBeDisabled()
  expect(submitted).toBe(1)
})

test('S3 user name appears in user and owner flows while copying the full access key', async ({
  page,
  systemServer,
}) => {
  await page.goto(systemServer.adminURL)
  await page.getByLabel('Username').fill('admin')
  await page.getByLabel('Password').fill('system-test-admin-password')
  await page.getByRole('button', { name: 'Sign in' }).click()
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
  const created = (await (await createdResponse).json()) as { access_key: string }
  await page
    .getByRole('dialog', { name: 'S3 credentials generated' })
    .getByRole('button', { name: 'Close' })
    .first()
    .click()
  const initialLabel = `E2E backup client (…${created.access_key.slice(-6)})`
  const userRow = page.getByRole('row').filter({ hasText: 'E2E backup client' })
  await expect(userRow).toContainText(initialLabel)
  await userRow.getByRole('button', { name: /^Actions for / }).click()
  await page.getByRole('menuitem', { name: 'Edit' }).click()
  const editDialog = page.getByRole('dialog', { name: 'Edit S3 user' })
  await editDialog.getByLabel('Name').fill('E2E archive client')
  await editDialog.getByRole('button', { name: 'Save' }).click()
  await expect(page.getByRole('row').filter({ hasText: 'E2E archive client' })).toBeVisible()

  await page.getByRole('link', { name: 'Buckets', exact: true }).click()
  await page.getByRole('button', { name: 'Create bucket' }).first().click()
  await page.getByRole('dialog', { name: 'Create bucket' }).getByLabel('Owner').click()
  await expect(
    page.getByRole('option', { name: `E2E archive client (…${created.access_key.slice(-6)}) (User+)` })
  ).toBeVisible()
  await page.getByRole('option', { name: `E2E archive client (…${created.access_key.slice(-6)}) (User+)` }).click()
  await page.getByRole('dialog', { name: 'Create bucket' }).getByLabel('Bucket name').fill('named-owner-e2e')
  await page.getByRole('dialog', { name: 'Create bucket' }).getByRole('button', { name: 'Create', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'named-owner-e2e' })).toBeVisible()
  await page.getByRole('tab', { name: 'Settings' }).click()
  const ownerNote = page.getByRole('note', { name: `Owner: ${created.access_key}` }).first()
  await expect(ownerNote).toContainText(`E2E archive client (…${created.access_key.slice(-6)})`)
  await page.context().grantPermissions(['clipboard-read', 'clipboard-write'])
  await ownerNote.locator('..').getByRole('button', { name: 'Copy Owner' }).click()
  await expect.poll(() => page.evaluate(() => navigator.clipboard.readText())).toBe(created.access_key)

  await page.getByRole('link', { name: 'Buckets', exact: true }).first().click()
  const bucketRow = page.getByRole('row').filter({ hasText: 'named-owner-e2e' })
  await expect(bucketRow).toContainText(`E2E archive client (…${created.access_key.slice(-6)})`)
  await bucketRow.getByRole('button', { name: 'Actions for named-owner-e2e' }).click()
  await page.getByRole('menuitem', { name: 'Settings' }).click()
  await page.getByRole('button', { name: 'Change owner' }).click()
  await page.getByRole('dialog', { name: 'Change bucket owner' }).getByLabel('Owner').click()
  await page.getByRole('option', { name: 'Internal root' }).click()
  await page.getByRole('dialog', { name: 'Change bucket owner' }).getByRole('button', { name: 'Review' }).click()
  await expect(page.getByRole('dialog', { name: 'Review bucket owner' })).toContainText(
    `E2E archive client (…${created.access_key.slice(-6)})`
  )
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
  await expect(longNameOwnerCell).toContainText(created.access_key.slice(-6))
  await expect
    .poll(() => longNameOwnerCell.evaluate((cell) => cell.getBoundingClientRect().width))
    .toBeLessThanOrEqual(256)
  await page.unroute('**/api/v1/s3-users')

  await page.route('**/api/v1/s3-users', (route) =>
    route.fulfill({ status: 500, contentType: 'application/json', body: '{"error":"unavailable"}' })
  )
  await page.reload()
  const fallbackRow = page.getByRole('row').filter({ hasText: 'named-owner-e2e' })
  await expect(fallbackRow).toContainText(created.access_key)
  await fallbackRow.getByRole('button', { name: 'Actions for named-owner-e2e' }).click()
  await page.getByRole('menuitem', { name: 'Settings' }).click()
  await page.getByRole('button', { name: 'Change owner' }).click()
  await expect(page.getByRole('dialog', { name: 'Change bucket owner' }).getByLabel('Owner')).toContainText(
    created.access_key
  )
})

test('admin session renewal follows trusted activity and sign-out cancels an in-flight request', async ({
  page,
  systemServer,
}) => {
  await page.addInitScript(() => {
    const state: AuthRefreshTestState = { requests: 0, completed: 0, aborted: 0, offsetMs: 0 }
    const testWindow = window as typeof window & { authRefreshTestState: typeof state }
    testWindow.authRefreshTestState = state
    const currentTime = Date.now.bind(Date)
    Date.now = () => currentTime() + state.offsetMs
  })
  await page.goto(systemServer.adminURL)
  await page.getByLabel('Username').fill('admin')
  await page.getByLabel('Password').fill('system-test-admin-password')
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible()

  await page.evaluate(() => {
    const state = (window as typeof window & { authRefreshTestState: AuthRefreshTestState }).authRefreshTestState
    state.offsetMs = 6 * 60 * 1000
    const originalFetch = window.fetch.bind(window)
    window.fetch = async (input, init) => {
      const requestURL = input instanceof Request ? input.url : input.toString()
      if (!requestURL.endsWith('/api/v1/auth/refresh')) {
        return originalFetch(input, init)
      }

      state.requests += 1
      if (state.requests === 1) {
        const response = await originalFetch(input, init)
        const session = (await response.json()) as { refresh_after: string }
        session.refresh_after = new Date(Date.now() + 60_000).toISOString()
        state.completed += 1
        return new Response(JSON.stringify(session), {
          status: response.status,
          headers: { 'Content-Type': 'application/json' },
        })
      }

      return new Promise<Response>((_resolve, reject) => {
        const signal = init?.signal ?? (input instanceof Request ? input.signal : undefined)
        const abort = () => {
          state.aborted += 1
          reject(new DOMException('The operation was aborted.', 'AbortError'))
        }
        if (signal?.aborted) {
          abort()
          return
        }
        signal?.addEventListener('abort', abort, { once: true })
      })
    }
  })

  await page.evaluate(() => {
    document.dispatchEvent(new Event('visibilitychange'))
    document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Tab' }))
  })
  expect((await readAuthRefreshTestState(page)).requests).toBe(0)

  await page.keyboard.press('Tab')
  await expect.poll(async () => (await readAuthRefreshTestState(page)).completed).toBe(1)
  await page.keyboard.press('Tab')
  expect((await readAuthRefreshTestState(page)).requests).toBe(1)

  await page.evaluate(() => {
    const state = (window as typeof window & { authRefreshTestState: AuthRefreshTestState }).authRefreshTestState
    state.offsetMs += 61_000
  })
  await page.keyboard.press('Tab')
  await page.keyboard.press('Tab')
  expect((await readAuthRefreshTestState(page)).requests).toBe(2)

  await page.getByRole('button', { name: 'Sign out' }).click()
  await expect(page.getByRole('heading', { name: 'SynapS3 Admin' })).toBeVisible()
  expect(await readAuthRefreshTestState(page)).toMatchObject({ requests: 2, completed: 1, aborted: 1 })
})
