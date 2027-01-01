import type { Page, Route } from '@playwright/test'
import type { WalletOperation, WalletOperationResponse, WalletOperationsResponse } from '../src/api/client'
import { expect, holdAdminEvent, signIn, test } from './fixtures'

async function expectSingleTransfer(page: Page, transfer: WalletOperation) {
  const response = await page.request.get(new URL('/api/v1/wallet/operations', page.url()).href)
  await expect(response).toBeOK()
  const { operations }: WalletOperationsResponse = await response.json()
  const { type, client_request_id, id, amount } = transfer
  expect(operations.filter((op) => op.type === type && op.client_request_id === client_request_id)).toEqual([
    expect.objectContaining({ id, amount }),
  ])
}

test('retrying an accepted fund after a lost response and partial refresh keeps one operation', async ({
  page,
  systemServer,
}) => {
  await page.clock.install()
  let partial = false
  const attempts: { client_request_id: string; amount: string }[] = []
  const accepted: WalletOperation[] = []
  await page.route('**/api/v1/wallet', async (route) => {
    if (!partial) return route.continue()
    const response = await route.fetch()
    const data = await response.json()
    await route.fulfill({ response, json: { ...data, payment_account: null } })
  })
  await page.route('**/api/v1/wallet/fund', async (route) => {
    attempts.push(route.request().postDataJSON())
    const response = await route.fetch()
    expect(response.status()).toBe(202)
    const { operation }: WalletOperationResponse = await response.json()
    accepted.push(operation)
    if (attempts.length === 1) return route.abort()
    return route.fulfill({ response })
  })
  await signIn(page, new URL('/wallet', systemServer.adminURL).href, 'Wallet')
  const amount = page.getByLabel('Fund USDFC')
  await amount.fill('2.000000000000000001')
  await page.getByRole('button', { name: 'Fund', exact: true }).click()
  const review = page.getByRole('alertdialog', { name: 'Confirm fund' })
  await expect(review).toBeVisible()
  expect(attempts).toHaveLength(0)
  const confirm = review.getByRole('button', { name: 'Confirm fund' })
  await confirm.click()
  await expect(review.getByRole('alert')).toBeVisible()
  expect(attempts).toEqual([{ client_request_id: expect.any(String), amount: '2000000000000000001' }])
  const [request] = attempts
  const [original] = accepted
  if (!request || !original) throw new Error('Expected the server to accept the fund request')
  expect(original).toMatchObject({ type: 'fund', ...request })
  for (partial of [true, false]) {
    const refresh = page.waitForResponse('**/api/v1/wallet')
    await page.clock.fastForward(30_001)
    await refresh
    await expect(amount).toHaveCount(partial ? 0 : 1)
    await expect(review.getByText('2.000000000000000001 USDFC', { exact: true })).toBeVisible()
    await expect(confirm).toBeEnabled()
    expect(attempts).toHaveLength(1)
  }
  await confirm.click()
  await expect(review).toBeHidden()
  expect(attempts).toHaveLength(2)
  expect(attempts[1]).toEqual(attempts[0])
  expect(accepted[1]).toMatchObject({ id: original.id, type: 'fund', ...request })
  await expectSingleTransfer(page, original)
  await expect(amount).toHaveValue('')
})

test('withdraw submits the exact amount to the withdrawal endpoint', async ({ page, systemServer }) => {
  await signIn(page, new URL('/wallet', systemServer.adminURL).href, 'Wallet')
  await page.getByLabel('Withdraw USDFC').fill('0.123456789012345678')
  await page.getByRole('button', { name: 'Withdraw', exact: true }).click()
  const review = page.getByRole('alertdialog', { name: 'Confirm withdraw' })
  await expect(review.getByText('0.123456789012345678 USDFC', { exact: true })).toBeVisible()
  const submitted = page.waitForResponse('**/api/v1/wallet/withdraw')
  await review.getByRole('button', { name: 'Confirm withdraw' }).click()
  const response = await submitted
  expect(response.status()).toBe(202)
  expect(response.request().method()).toBe('POST')
  const request = response.request().postDataJSON()
  expect(request).toEqual({ client_request_id: expect.any(String), amount: '123456789012345678' })
  const { operation }: WalletOperationResponse = await response.json()
  expect(operation).toMatchObject({ type: 'withdraw', ...request })
  await expectSingleTransfer(page, operation)
  await expect(review).toBeHidden()
})

test('a wallet review is unavailable while the wallet is unconfigured or cannot be loaded', async ({
  page,
  systemServer,
}) => {
  await page.clock.install()
  let mode: 'ready' | 'unconfigured' | 'unavailable' = 'ready'
  let attempts = 0
  await page.route('**/api/v1/wallet', (route) => {
    if (mode === 'unconfigured') return route.fulfill({ json: { configured: false } })
    if (mode === 'unavailable') return route.fulfill({ status: 503 })
    return route.continue()
  })
  await page.route('**/api/v1/wallet/fund', (route) => {
    attempts++
    return route.abort()
  })
  await signIn(page, new URL('/wallet', systemServer.adminURL).href, 'Wallet')
  await page.getByLabel('Fund USDFC').fill('7')
  await page.getByRole('button', { name: 'Fund', exact: true }).click()
  const review = page.getByRole('alertdialog', { name: 'Confirm fund' })
  await expect(review).toBeVisible()
  for (const state of ['unconfigured', 'unavailable'] as const) {
    mode = state
    await page.clock.fastForward(30_001)
    const message = state === 'unconfigured' ? 'Wallet not configured' : 'Could not load wallet'
    await expect(page.getByText(message, { exact: true })).toBeVisible()
    await expect(review).toHaveCount(0)
    mode = 'ready'
    await page.clock.fastForward(30_001)
    await expect(review.getByText('7 USDFC', { exact: true })).toBeVisible()
  }
  await review.getByRole('button', { name: 'Cancel' }).click()
  expect(attempts).toBe(0)
})

function fundOperation(): WalletOperation {
  const timestamp = '2026-10-01T12:00:00Z'
  return {
    id: 7,
    type: 'fund',
    client_request_id: 'fund-request',
    status: 'submitted',
    amount: '1000000000000000000',
    last_error: 'Confirmation delayed',
    created_at: timestamp,
    updated_at: timestamp,
  }
}

test('an open wallet diagnostic closes when confirmation clears the error', async ({ page, systemServer }) => {
  const sendEvent = await holdAdminEvent(page)
  const operation = fundOperation()
  await page.route('**/api/v1/wallet/operations?*', (route) => route.fulfill({ json: { operations: [operation] } }))
  await signIn(page, new URL('/wallet', systemServer.adminURL).href, 'Wallet')
  await page.getByRole('button', { name: 'Confirmation delayed' }).click()
  const details = page.getByRole('dialog', { name: 'Operation details' })
  await expect(details).toContainText('Confirmation delayed')
  operation.status = 'confirmed'
  operation.updated_at = '2026-10-01T12:00:10Z'
  delete operation.last_error
  await sendEvent({ topic: 'wallet_operation_updated', operation })
  await expect(details).toBeHidden()
  await expect(page.getByRole('cell', { name: 'Confirmed', exact: true })).toBeVisible()
  await expect(page.getByText('Confirmation delayed')).toHaveCount(0)
})

test('a successful approval retry closes the error even when no transaction was needed', async ({
  page,
  systemServer,
}) => {
  await page.clock.install()
  const operation = pendingApproval()
  operation.status = 'failed'
  operation.last_error = 'Wallet operation was not sent'
  await page.route('**/api/v1/wallet/operations?*', (route) => route.fulfill({ json: { operations: [operation] } }))
  await signIn(page, new URL('/wallet', systemServer.adminURL).href, 'Wallet')
  await page.getByRole('button', { name: 'Wallet operation was not sent' }).click()
  const details = page.getByRole('dialog', { name: 'Operation details' })
  await expect(details).toContainText('Wallet operation was not sent')

  operation.status = 'confirmed'
  operation.updated_at = '2026-10-01T12:00:10Z'
  delete operation.last_error
  await page.clock.fastForward(15_001)
  await expect(page.locator('table').getByText('Confirmed', { exact: true })).toBeVisible()
  await expect(details).toBeHidden()
  await page.getByRole('button', { name: 'Already approved' }).click()
  await expect(details).toContainText('Already approved')
  const poll = page.waitForResponse('**/api/v1/wallet/operations?*')
  await page.clock.fastForward(15_001)
  await poll
  await expect(details).toContainText('Already approved')
})

test('a retried operation cannot reopen its old diagnostic over another fund confirmation', async ({
  page,
  systemServer,
}) => {
  await page.clock.install()
  const operation = fundOperation()
  operation.status = 'failed'
  operation.last_error = 'Transfer failed'
  await page.route('**/api/v1/wallet/operations?*', (route) => route.fulfill({ json: { operations: [operation] } }))
  await signIn(page, new URL('/wallet', systemServer.adminURL).href, 'Wallet')
  await page.getByRole('button', { name: 'Transfer failed' }).click()
  const details = page.getByRole('dialog', { name: 'Operation details' })
  await expect(details).toBeVisible()

  operation.status = 'pending'
  delete operation.last_error
  await page.clock.fastForward(15_001)
  await expect(details).toBeHidden()
  await page.getByLabel('Fund USDFC').fill('0.5')
  await page.getByRole('button', { name: 'Fund', exact: true }).click()
  const review = page.getByRole('alertdialog', { name: 'Confirm fund' })
  const confirm = review.getByRole('button', { name: 'Confirm fund' })
  await expect(page.locator('[role=alertdialog]:focus-within')).toBeVisible()
  await confirm.focus()
  await expect(confirm).toBeFocused()

  operation.status = 'failed'
  operation.last_error = 'Transfer rejected'
  await page.clock.fastForward(15_001)
  await expect(page.locator('table').getByText('Transfer rejected')).toBeVisible()
  await expect(details).toBeHidden()
  await expect(confirm).toBeFocused()
  await review.getByRole('button', { name: 'Cancel' }).click()
  await page.getByRole('button', { name: 'Transfer rejected' }).click()
  await expect(details).toContainText('Transfer rejected')
})

test('wallet history retries an initial failure and keeps stale rows until refresh succeeds', async ({
  page,
  systemServer,
}) => {
  await page.clock.install()
  const operation = fundOperation()
  let unavailable = true
  await page.route('**/api/v1/wallet/operations?*', (route) =>
    unavailable ? route.fulfill({ status: 503 }) : route.fulfill({ json: { operations: [operation] } })
  )
  await signIn(page, new URL('/wallet', systemServer.adminURL).href, 'Wallet')
  const retry = page.getByRole('button', { name: 'Retry', exact: true })
  await expect(page.getByText('Could not load wallet operations')).toBeVisible()
  await expect(page.getByText('No wallet operations yet.')).toHaveCount(0)
  unavailable = false
  await retry.click()
  const previous = page.getByRole('button', { name: 'Confirmation delayed' })
  await expect(previous).toBeVisible()
  unavailable = true
  await page.clock.fastForward(15_001)
  await expect(retry).toBeVisible()
  await expect(previous).toBeVisible()
  const warning = page.getByText(/history may be out of date/i)
  await expect(warning).toBeVisible()
  unavailable = false
  operation.status = 'confirmed'
  delete operation.last_error
  await retry.click()
  await expect(page.getByRole('cell', { name: 'Confirmed', exact: true })).toBeVisible()
  await expect(previous).toHaveCount(0)
  await expect(warning).toHaveCount(0)
  await expect(retry).toHaveCount(0)
})

for (const phase of ['initial', 'background'] as const) {
  test(`a late ${phase} history response cannot erase a fund received from another window`, async ({
    page,
    context,
    systemServer,
  }) => {
    const wallet = new URL('/wallet', systemServer.adminURL).href
    const stream = page.waitForResponse('**/api/v1/events')
    const history = '**/api/v1/wallet/operations?*'
    const delayed = Promise.withResolvers<Route>()
    const delayAt = phase === 'initial' ? 1 : 2
    let reads = 0
    await page.route(history, (route) => {
      reads++
      if (reads < delayAt) return route.continue()
      if (reads === delayAt) return delayed.resolve(route)
      return route.fulfill({ status: 503 })
    })
    await signIn(page, wallet, 'Wallet')
    expect((await stream).ok()).toBe(true)
    const empty = page.getByText('No wallet operations yet.')
    if (phase === 'background') {
      await expect(empty).toBeVisible()
      await page.getByRole('button', { name: 'Refresh', exact: true }).click()
    }
    const held = await delayed.promise
    const before = await held.fetch()
    const snapshot: WalletOperationsResponse = await before.json()
    expect(snapshot.operations).toEqual([])

    const writer = await context.newPage()
    await writer.goto(wallet)
    await writer.getByLabel('Fund USDFC').fill('0.5')
    await writer.getByRole('button', { name: 'Fund', exact: true }).click()
    const submitted = writer.waitForResponse('**/api/v1/wallet/fund')
    await writer.getByRole('button', { name: 'Confirm fund' }).click()
    expect((await submitted).status()).toBe(202)
    const fund = page.getByRole('cell', { name: 'Fund', exact: true })
    await expect(fund).toBeVisible()
    await writer.close()

    await held.fulfill({ response: before })
    const warning = page.getByText(/history may be out of date/i)
    await expect(warning).toBeVisible()
    await expect(fund).toBeVisible()
    await expect(empty).toBeHidden()
    await page.unroute(history)
    await page.getByRole('button', { name: 'Retry', exact: true }).click()
    await expect(warning).toBeHidden()
    await expect(fund).toBeVisible()
  })
}

test('expanding wallet history does not reopen an operation displaced by a newer one', async ({
  page,
  systemServer,
}) => {
  const sendEvent = await holdAdminEvent(page)
  const operation = (id: number): WalletOperation => ({
    id,
    type: 'fund',
    client_request_id: 'fund-' + id,
    amount: '1000000000000000000',
    status: id === 1 ? 'failed' : 'confirmed',
    last_error: id === 1 ? 'Transfer expired' : undefined,
    created_at: new Date(Date.UTC(2026, 9, 1, 12, id)).toISOString(),
    updated_at: new Date(Date.UTC(2026, 9, 1, 12, id)).toISOString(),
  })
  const operations = Array.from({ length: 10 }, (_, index) => operation(10 - index))
  await page.route('**/api/v1/wallet/operations?*', (route) => {
    const limit = Number(new URL(route.request().url()).searchParams.get('limit'))
    return route.fulfill({ json: { operations: operations.slice(0, limit) } })
  })
  await signIn(page, new URL('/wallet', systemServer.adminURL).href, 'Wallet')
  const diagnostic = page.getByRole('button', { name: 'Transfer expired' })
  await diagnostic.click()
  const details = page.getByRole('dialog', { name: 'Operation details' })
  await expect(details).toBeVisible()
  const next = operation(11)
  operations.unshift(next)
  await sendEvent({ topic: 'wallet_operation_updated', operation: next })
  await expect(details).toBeHidden()
  await expect(diagnostic).toHaveCount(0)
  await page.getByRole('button', { name: 'Show more' }).click()
  await expect(diagnostic).toBeVisible()
  await expect(details).toBeHidden()
})

function approvalReadiness(confirmed: boolean) {
  const status = confirmed ? 'ready' : 'blocked'
  const message = confirmed ? 'Approval received' : 'Waiting for approval'
  return {
    status,
    checked_at: '2026-10-01T12:00:00Z',
    mode: 'runtime',
    checks: [{ id: 'fwss_approval', status, message }],
  }
}

test('approval confirmed by history alone refreshes readiness once across polls and navigation', async ({
  page,
  systemServer,
}) => {
  await page.clock.install()
  let operation: WalletOperation | undefined
  let reads = 0
  await page.route('**/api/v1/filecoin/readiness', (route) => {
    reads++
    return route.fulfill({ json: approvalReadiness(operation?.status === 'confirmed') })
  })
  await page.route('**/api/v1/wallet/operations?*', (route) =>
    route.fulfill({ json: { operations: operation ? [operation] : [] } })
  )
  await page.route('**/api/v1/wallet/approve', async (route) => {
    const payload = route.request().postDataJSON()
    expect(payload).toEqual({ client_request_id: expect.any(String) })
    const response = await route.fetch()
    expect(response.status()).toBe(202)
    const data: WalletOperationResponse = await response.json()
    operation = data.operation
    expect(operation).toMatchObject({ type: 'approve', status: 'pending', ...payload })
    return route.fulfill({ response })
  })
  await signIn(page, new URL('/wallet', systemServer.adminURL).href, 'Wallet')
  const approval = page.getByRole('button', { name: 'Approve FWSS' })
  await approval.click()
  const review = page.getByRole('alertdialog', { name: 'Confirm FWSS approval' })
  await expect(review.getByText('No USDFC transfer', { exact: true })).toBeVisible()
  await review.getByRole('button', { name: 'Approve FWSS' }).click()
  await expect(review).toBeHidden()
  await expect(page.getByRole('cell', { name: 'Pending', exact: true })).toBeVisible()
  await expect(page.getByText('Waiting for approval', { exact: true })).toBeVisible()
  if (!operation) throw new Error('Expected an approval')
  const before = reads
  operation.status = 'confirmed'
  await page.clock.fastForward(15_001)
  await expect(page.getByRole('cell', { name: 'Confirmed', exact: true })).toBeVisible()
  await expect(page.getByText('Approval received', { exact: true })).toBeVisible()
  await expect(approval).toHaveCount(0)
  const nextPoll = page.waitForResponse('**/api/v1/wallet/operations?*')
  await page.clock.fastForward(15_001)
  await nextPoll
  await page.getByRole('link', { name: 'Overview', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'Overview', exact: true })).toBeVisible()
  await page.clock.fastForward(6_000)
  const onReturn = page.waitForResponse('**/api/v1/wallet/operations?*')
  await page.getByRole('link', { name: 'Wallet', exact: true }).click()
  await onReturn
  await expect(page.getByText('Approval received', { exact: true })).toBeVisible()
  await expect(approval).toHaveCount(0)
  expect(reads).toBe(before + 1)
})

function pendingApproval(): WalletOperation {
  return {
    id: 3,
    type: 'approve',
    amount: '0',
    client_request_id: 'approval',
    status: 'pending',
    created_at: '2026-10-01T12:00:00Z',
    updated_at: '2026-10-01T12:00:00Z',
  }
}

test('an open approval review expires when another approval is confirmed', async ({ page, systemServer }) => {
  const sendEvent = await holdAdminEvent(page)
  const operation = pendingApproval()
  await page.route('**/api/v1/wallet/operations?*', (route) => route.fulfill({ json: { operations: [operation] } }))
  const readiness = '**/api/v1/filecoin/readiness'
  await page.route(readiness, (route) => route.fulfill({ json: approvalReadiness(false) }), { times: 1 })
  await signIn(page, new URL('/wallet', systemServer.adminURL).href, 'Wallet')
  await page.getByRole('button', { name: 'Approve FWSS' }).click()
  const review = page.getByRole('alertdialog', { name: 'Confirm FWSS approval' })
  const confirm = review.getByRole('button', { name: 'Approve FWSS' })
  await expect(confirm).toBeEnabled()

  const refresh = Promise.withResolvers<Route>()
  await page.route(readiness, (route) => refresh.resolve(route))
  operation.status = 'confirmed'
  await sendEvent({ topic: 'wallet_operation_updated', operation })
  const held = await refresh.promise
  await expect(confirm).toBeDisabled()
  await held.continue()
  await expect(page.getByText('FWSS approval is sufficient.', { exact: true })).toBeVisible()
  await expect(review).toBeHidden()
  await expect(page.getByRole('button', { name: 'Approve FWSS' })).toHaveCount(0)
})

test('returning to the wallet picks up an approval confirmed while away', async ({ page, systemServer }) => {
  await page.clock.install()
  const operation = pendingApproval()
  let reads = 0
  await page.route('**/api/v1/filecoin/readiness', (route) => {
    reads++
    return route.fulfill({ json: approvalReadiness(operation.status === 'confirmed') })
  })
  await page.route('**/api/v1/wallet/operations?*', (route) => route.fulfill({ json: { operations: [operation] } }))
  await signIn(page, new URL('/wallet', systemServer.adminURL).href, 'Wallet')
  await expect(page.getByRole('cell', { name: 'Pending', exact: true })).toBeVisible()
  const approve = page.getByRole('button', { name: 'Approve FWSS' })
  await expect(approve).toBeVisible()
  await page.getByRole('link', { name: 'Overview', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'Overview', exact: true })).toBeVisible()
  operation.status = 'confirmed'
  await page.clock.fastForward(6_000)
  await page.getByRole('link', { name: 'Wallet', exact: true }).click()
  await expect(page.getByRole('cell', { name: 'Confirmed', exact: true })).toBeVisible()
  await expect(page.getByText('Approval received', { exact: true })).toBeVisible()
  await expect(approve).toHaveCount(0)
  expect(reads).toBe(2)
})

test('an approval event during the first readiness read supersedes the late blocked result', async ({
  page,
  systemServer,
}) => {
  await page.clock.install()
  const sendEvent = await holdAdminEvent(page)
  const initial = Promise.withResolvers<void>()
  const history = Promise.withResolvers<void>()
  const operation = pendingApproval()
  let reads = 0
  await page.route('**/api/v1/filecoin/readiness', async (route) => {
    const snapshot = approvalReadiness(operation.status === 'confirmed')
    if (++reads === 1) await initial.promise
    return route.fulfill({ json: snapshot })
  })
  await page.route('**/api/v1/wallet/operations?*', async (route) => {
    if (operation.status === 'confirmed') await history.promise
    return route.fulfill({ json: { operations: [operation] } })
  })
  await signIn(page, new URL('/wallet', systemServer.adminURL).href, 'Wallet')
  await expect(page.getByRole('cell', { name: 'Pending', exact: true })).toBeVisible()
  await expect.poll(() => reads).toBe(1)
  operation.status = 'confirmed'
  await sendEvent({ topic: 'wallet_operation_updated', operation })
  await expect(page.getByRole('cell', { name: 'Confirmed', exact: true })).toBeVisible()
  initial.resolve()
  await expect(page.getByText('Approval received', { exact: true })).toBeVisible()
  const refreshed = page.waitForResponse('**/api/v1/wallet/operations?*')
  history.resolve()
  await refreshed
  const poll = page.waitForResponse('**/api/v1/wallet/operations?*')
  await page.clock.fastForward(15_001)
  await poll
  await expect(page.getByRole('button', { name: 'Approve FWSS' })).toHaveCount(0)
  expect(reads).toBe(2)
})
