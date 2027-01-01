import assert from 'node:assert/strict'
import { test } from 'vitest'

import type { FilecoinReadinessData, PaymentAccountData, WalletOperation } from '../src/api/client'
import {
  buildWalletOperationConfirmation,
  createWalletOperationDraft,
  decimalToBaseUnits,
  fundedUntilCaption,
  fundedUntilTone,
  topUpNeeded,
  walletFwssApprovalState,
  walletOperationDetail,
  walletOperationDialogShouldClearDraft,
} from '../src/lib/wallet-operations'

test('wallet fund action requires an explicit confirmation summary', () => {
  const confirmation = buildWalletOperationConfirmation({
    type: 'fund',
    amountBaseUnits: '1000000000000000000',
    decimals: 18,
  })

  assert.equal(confirmation.title, 'Confirm fund')
  assert.equal(confirmation.amount, '1 USDFC')
  assert.equal(confirmation.actionLabel, 'Confirm fund')
})

test.each([
  { type: 'fund', decimals: 18, input: '2.000000000000000001', units: '2000000000000000001' },
  { type: 'withdraw', decimals: 18, input: '0.000000000000000001', units: '1' },
  { type: 'withdraw', decimals: 9, input: '9007199254740993.123456789', units: '9007199254740993123456789' },
] as const)('wallet $type confirmation shows the exact amount of $input USDFC', ({ type, decimals, input, units }) => {
  const parsed = decimalToBaseUnits(input, decimals)
  assert.ok(parsed.ok)
  const draft = createWalletOperationDraft({ type, decimals, amountBaseUnits: parsed.value.toString() })

  assert.equal(draft.confirmation.amount, `${input} USDFC`)
  assert.equal(draft.type, type)
  assert.equal(draft.payload.amount, units)
})

test('wallet approve action has no transfer amount', () => {
  const draft = createWalletOperationDraft({
    type: 'approve',
    amountBaseUnits: '0',
    decimals: 18,
    requestPrefix: 'approve-fwss',
  })

  assert.equal(draft.confirmation.title, 'Confirm FWSS approval')
  assert.equal(draft.confirmation.amount, 'No USDFC transfer')
  assert.match(draft.payload.client_request_id, /^approve-fwss-/)
  assert.deepEqual(Object.keys(draft.payload), ['client_request_id'])
})

test('wallet withdraw confirmation warns only above the withdrawable amount', () => {
  const confirmation = (amountBaseUnits: string, withdrawableBaseUnits?: string | null) =>
    createWalletOperationDraft({ type: 'withdraw', amountBaseUnits, decimals: 18, withdrawableBaseUnits }).confirmation

  assert.match(confirmation('101', '100').warning ?? '', /more than the withdrawable amount/)
  assert.equal(confirmation('100', '100').warning, undefined)
  assert.equal(confirmation('101', null).warning, undefined)
  assert.equal(
    createWalletOperationDraft({ type: 'fund', amountBaseUnits: '101', decimals: 18, withdrawableBaseUnits: '100' })
      .confirmation.warning,
    undefined
  )
})

test('separate wallet operations with identical amounts have distinct request IDs', () => {
  const input = { type: 'fund', amountBaseUnits: '1000000000000000000', decimals: 18 } as const
  const first = createWalletOperationDraft(input)
  const second = createWalletOperationDraft(input)
  assert.notEqual(first.payload.client_request_id, second.payload.client_request_id)
})

test('wallet operation confirmation keeps the draft while submit is pending', () => {
  assert.equal(walletOperationDialogShouldClearDraft('dismiss', true), false)
  assert.equal(walletOperationDialogShouldClearDraft('dismiss', false), true)
  assert.equal(walletOperationDialogShouldClearDraft('success', false), true)
})

test('wallet FWSS approval action follows readiness state', () => {
  const ready = walletFwssApprovalState({
    readiness: readinessData('ready', [
      { id: 'fwss_approval', status: 'ready', message: 'FWSS approval is sufficient.' },
    ]),
  })
  assert.equal(ready.status, 'ready')
  assert.equal(ready.canApprove, false)

  const blocked = walletFwssApprovalState({
    readiness: readinessData('blocked', [
      {
        id: 'fwss_approval',
        status: 'blocked',
        message: 'FWSS payment approval is missing or too low.',
        action: 'Approve FWSS spending before uploading to Filecoin.',
      },
    ]),
  })
  assert.equal(blocked.status, 'blocked')
  assert.equal(blocked.canApprove, true)
  assert.equal(blocked.action, 'Approve FWSS spending before uploading to Filecoin.')

  const blockedWithoutMessage = walletFwssApprovalState({
    readiness: readinessData('blocked', [{ id: 'fwss_approval', status: 'blocked', message: '' }]),
  })
  assert.equal(blockedWithoutMessage.message, 'FWSS approval is required.')

  const unknown = walletFwssApprovalState({
    readiness: readinessData('unknown', [
      { id: 'fwss_approval', status: 'unknown', message: 'FWSS approval could not be checked.' },
    ]),
  })
  assert.equal(unknown.status, 'unknown')
  assert.equal(unknown.canApprove, false)

  assert.equal(walletFwssApprovalState({ readiness: readinessData('ready', []) }).canApprove, false)
  assert.equal(
    walletFwssApprovalState({
      readiness: readinessData('blocked', [
        { id: 'fwss_approval', status: 'blocked', message: 'FWSS approval is required.' },
      ]),
      isLoading: true,
    }).canApprove,
    false
  )
  assert.equal(
    walletFwssApprovalState({
      readiness: readinessData('blocked', [
        { id: 'fwss_approval', status: 'blocked', message: 'FWSS approval is required.' },
      ]),
      error: new Error('readiness unavailable'),
    }).canApprove,
    false
  )
})

test('wallet operation detail exposes failure reason', () => {
  const operation: WalletOperation = {
    id: 1,
    type: 'fund',
    client_request_id: 'request-1',
    amount: '1',
    status: 'failed',
    last_error: 'receipt lookup failed: rpc timeout',
    created_at: '2026-05-06T00:00:00Z',
    updated_at: '2026-05-06T00:00:00Z',
  }

  assert.equal(walletOperationDetail(operation), 'receipt lookup failed: rpc timeout')
})

test('wallet operation detail keeps long failure text intact', () => {
  const longError = [
    'receipt lookup failed: rpc timeout after 30s',
    'provider: calibration-usdfc-payments',
    'tx: 0x1234567890abcdef'.repeat(12),
  ].join('\n')
  const operation: WalletOperation = {
    id: 1,
    type: 'fund',
    client_request_id: 'request-1',
    amount: '1',
    status: 'failed',
    last_error: longError,
    created_at: '2026-05-06T00:00:00Z',
    updated_at: '2026-05-06T00:00:00Z',
  }

  assert.equal(walletOperationDetail(operation), longError)
})

test('wallet operation detail identifies no-op approve', () => {
  const operation: WalletOperation = {
    id: 1,
    type: 'approve',
    client_request_id: 'approve-1',
    amount: '0',
    status: 'confirmed',
    created_at: '2026-05-06T00:00:00Z',
    updated_at: '2026-05-06T00:00:00Z',
  }

  assert.equal(walletOperationDetail(operation), 'Already approved')
})

test('wallet decimal input rejects more than 18 fractional digits', () => {
  const parsed = decimalToBaseUnits('1.1234567890123456789', 18)

  assert.equal(parsed.ok, false)
})

const account: PaymentAccountData = {
  funds: '100',
  available_funds: '80000',
  withdrawable_funds: null,
  lockup_current: '20',
  lockup_rate: '1',
  lockup_last_settled_at: '1',
  funded_until_epoch: '2',
  lockup_rate_per_day: '2880',
  lockup_rate_per_month: '86400',
  no_active_spend: false,
}

test('wallet runway top-up uses target shortfall rather than a direct multiple', () => {
  assert.equal(topUpNeeded(account, 86_400).toString(), '6400')
  assert.equal(topUpNeeded(account, 518_400).toString(), '438400')
})

test('wallet runway top-up is not needed when there is no active spend', () => {
  const inactive = {
    ...account,
    available_funds: '1',
    funded_until_epoch: '115792089237316195423570985008687907853269984665640564039457584007913129639935',
    no_active_spend: true,
  }

  assert.equal(topUpNeeded(inactive, 86_400).toString(), '0')
})

test('funded until tone highlights low runway ranges', () => {
  const base = {
    ...account,
    available_funds: '20',
    lockup_current: '80',
    lockup_rate: '2',
    lockup_rate_per_day: '5760',
    lockup_rate_per_month: '172800',
  }

  assert.equal(fundedUntilTone({ ...base, runway_seconds: 6 * 86_400 }), 'danger')
  assert.equal(fundedUntilCaption({ ...base, runway_seconds: 6 * 86_400 }), 'Under 7 days')
  assert.equal(fundedUntilTone({ ...base, runway_seconds: 20 * 86_400 }), 'warning')
  assert.equal(fundedUntilCaption({ ...base, runway_seconds: 20 * 86_400 }), 'Under 1 month')
  assert.equal(fundedUntilTone({ ...base, runway_seconds: 45 * 86_400 }), 'neutral')
  assert.equal(fundedUntilTone({ ...base, no_active_spend: true, runway_seconds: undefined }), 'neutral')
})

function readinessData(
  status: FilecoinReadinessData['status'],
  checks: FilecoinReadinessData['checks']
): FilecoinReadinessData {
  return {
    status,
    mode: 'runtime',
    checked_at: '2026-06-22T00:00:00Z',
    checks,
  }
}
