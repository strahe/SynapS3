<script lang="ts">
  import { ArrowDownToLineIcon, ArrowUpFromLineIcon, Clock01Icon, ShieldCheckIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { createQuery } from '@tanstack/svelte-query'
  import type { WalletData, WalletOperationType } from '@/api/client'
  import { errorMessage } from '@/lib/errors'
  import { filecoinReadinessStatusLabel, filecoinReadinessStatusTone } from '@/lib/filecoin-readiness'
  import {
    baseUnitsToDecimal,
    createWalletOperationDraft,
    decimalToBaseUnits,
    topUpNeeded,
    type WalletOperationDialogCloseReason,
    type WalletOperationDraft,
    walletFwssApprovalState,
    walletOperationDialogShouldClearDraft,
  } from '@/lib/wallet-operations'
  import { mutations, queries } from '@/queries'
  import Banner from '$lib/components/app/Banner.svelte'
  import ObjectFeeEstimate from '$lib/components/app/ObjectFeeEstimate.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import * as AlertDialog from '$lib/components/ui/alert-dialog/index.js'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Card from '$lib/components/ui/card/index.js'
  import * as Field from '$lib/components/ui/field/index.js'
  import { Input } from '$lib/components/ui/input/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'
  import { formatTokenAmount } from '$lib/utils'
  import PaymentAccountStats from './PaymentAccountStats.svelte'

  let { wallet, decimals }: { wallet: WalletData | undefined; decimals: number } = $props()
  const account = $derived(wallet?.payment_account)
  const transfers = [
    { type: 'fund', label: 'Fund', icon: ArrowDownToLineIcon },
    { type: 'withdraw', label: 'Withdraw', icon: ArrowUpFromLineIcon },
  ] as const
  const targets = [
    { label: '30 days', epochs: 86_400 },
    { label: '3 months', epochs: 259_200 },
    { label: '6 months', epochs: 518_400 },
  ]
  const settings = createQuery(() => queries.settings())
  const readiness = createQuery(() => queries.filecoinReadiness(!!wallet))
  const approval = $derived(
    walletFwssApprovalState({
      readiness: readiness.data,
      error: readiness.error,
      isLoading: readiness.isLoading || readiness.isFetching,
    })
  )
  const requests = {
    fund: mutations.walletFund(),
    withdraw: mutations.walletWithdraw(),
    approve: mutations.walletApprove(),
  }
  const pending = $derived(requests.fund.isPending || requests.withdraw.isPending || requests.approve.isPending)
  const amounts = $state({ fund: '', withdraw: '' })
  let invalid = $state.raw<{ field: string; message: string } | null>(null)
  let notice = $state('')
  let draft = $state.raw<(WalletOperationDraft & { clear?: 'fund' | 'withdraw' }) | null>(null)
  const failure = $derived(draft && requests[draft.type].error)
  const confirmDisabled = $derived(pending || (draft?.type === 'approve' && !approval.canApprove))

  $effect(() => {
    if (draft?.type === 'approve' && approval.status === 'ready') close('dismiss')
  })

  function queue(type: WalletOperationType, amountBaseUnits: string, prefix?: string) {
    if (!account || pending || draft) return
    requests[type].reset()
    notice = ''
    invalid = null
    const operation = createWalletOperationDraft({
      type,
      amountBaseUnits,
      decimals,
      requestPrefix: prefix,
      withdrawableBaseUnits: account.withdrawable_funds,
    })
    draft = { ...operation, clear: prefix || type === 'approve' ? undefined : type }
  }

  function submit(type: 'fund' | 'withdraw') {
    const amount = decimalToBaseUnits(amounts[type], decimals)
    if (!amount.ok) {
      invalid = { field: type, message: amount.error }
      return
    }
    queue(type, amount.value.toString())
  }

  function withdrawMax() {
    if (account?.withdrawable_funds == null) return
    amounts.withdraw = baseUnitsToDecimal(account.withdrawable_funds, decimals)
    invalid = null
  }

  function topUp(amount: bigint, label: string) {
    if (amount <= 0n) {
      notice = `Runway already meets ${label}`
      invalid = null
      return
    }
    queue('fund', amount.toString(), `runway-${label.replace(/\s+/g, '-')}`)
  }

  function close(reason: WalletOperationDialogCloseReason) {
    if (!draft || !walletOperationDialogShouldClearDraft(reason, pending)) return
    if (reason === 'success' && draft.clear) amounts[draft.clear] = ''
    requests[draft.type].reset()
    draft = null
  }

  function confirm() {
    if (!wallet || !draft || confirmDisabled) return
    const onSuccess = () => close('success')
    if (draft.type === 'approve') {
      requests.approve.mutate(draft.payload, { onSuccess })
    } else {
      requests[draft.type].mutate(draft.payload, { onSuccess })
    }
  }
</script>

{#if wallet}
  <Card.Root>
    <Card.Header><Card.Title>USDFC payment account</Card.Title></Card.Header>
    <Card.Content class="flex min-w-0 flex-col gap-4">
      {#if account}
        <PaymentAccountStats {account} {decimals} />
        <ObjectFeeEstimate copies={settings.data?.runtime_filecoin_default_copies} />
        <Field.Group class="grid lg:grid-cols-2">
          {#each transfers as transfer (transfer.type)}
            {const error = $derived(invalid?.field === transfer.type ? invalid.message : undefined)}
            <Field.Field data-invalid={!!error} data-disabled={pending} class="min-w-0">
              <Field.Label for={`wallet-${transfer.type}`}>{transfer.label} USDFC</Field.Label>
              <div class="flex min-w-0 items-center gap-2">
                <Input
                  id={`wallet-${transfer.type}`}
                  inputmode="decimal"
                  placeholder="0.0"
                  bind:value={amounts[transfer.type]}
                  oninput={() => {
                    if (error) invalid = null
                  }}
                  aria-invalid={!!error}
                  disabled={pending}
                />
                {#if transfer.type === 'withdraw'}
                  <Button
                    variant="outline"
                    disabled={pending || account.withdrawable_funds == null}
                    onclick={withdrawMax}
                  >
                    Max
                  </Button>
                {/if}
                <Button disabled={pending} onclick={() => submit(transfer.type)}>
                  <HugeiconsIcon icon={transfer.icon} data-icon="inline-start" aria-hidden="true" />
                  {transfer.label}
                </Button>
              </div>
              {#if error}
                <Field.Error>{error}</Field.Error>
              {/if}
            </Field.Field>
          {/each}
        </Field.Group>

        <div class="flex flex-wrap items-center justify-between gap-3 rounded-md border p-3">
          <div class="flex min-w-0 flex-col gap-1">
            <div class="flex flex-wrap items-center gap-2">
              <h3 class="font-medium">FWSS approval</h3>
              <StatusBadge tone={filecoinReadinessStatusTone(approval.status)}>
                {filecoinReadinessStatusLabel(approval.status)}
              </StatusBadge>
            </div>
            <p class="wrap-anywhere">{approval.message}</p>
            <p class="text-muted-foreground">
              Filecoin Warm Storage Service (FWSS) spends USDFC from this account for storage payments.
            </p>
            {#if approval.action}
              <p class="wrap-anywhere text-muted-foreground">{approval.action}</p>
            {/if}
          </div>
          {#if approval.canApprove}
            <Button variant="outline" disabled={pending} onclick={() => queue('approve', '0', 'approve-fwss')}>
              <HugeiconsIcon icon={ShieldCheckIcon} data-icon="inline-start" aria-hidden="true" />
              Approve FWSS
            </Button>
          {/if}
        </div>

        <div class="flex flex-col gap-2">
          <h3 class="text-muted-foreground">Top up to target runway</h3>
          <div class="grid gap-2 sm:grid-cols-3">
            {#each targets as target (target.label)}
              {const amount = $derived(topUpNeeded(account, target.epochs))}
              {const formatted = $derived(formatTokenAmount(amount.toString(), decimals, 'USDFC'))}
              <Button
                variant="outline"
                class="h-auto min-w-0 flex-wrap justify-start gap-x-2 py-1.5"
                disabled={pending || account.no_active_spend}
                onclick={() => topUp(amount, target.label)}
                title={`Additional needed: ${formatted}`}
              >
                <HugeiconsIcon icon={Clock01Icon} data-icon="inline-start" aria-hidden="true" />
                To {target.label}
                <span class="min-w-0 truncate text-muted-foreground">
                  {account.no_active_spend ? 'Not needed' : amount > 0n ? formatted : 'Already funded'}
                </span>
              </Button>
            {/each}
          </div>
          {#if notice}
            <p class="text-muted-foreground" role="status">{notice}</p>
          {/if}
        </div>
      {:else}
        <p class="text-muted-foreground">USDFC payment account data unavailable</p>
      {/if}
    </Card.Content>
  </Card.Root>

  <AlertDialog.Root
    bind:open={
      () => !!draft,
      (open) => {
        if (!open) close('dismiss')
      }
    }
  >
    <AlertDialog.Content class="max-h-[90dvh] overflow-y-auto">
      <AlertDialog.Header>
        <AlertDialog.Title>{draft?.confirmation.title ?? 'Confirm operation'}</AlertDialog.Title>
        <AlertDialog.Description>{draft?.confirmation.description}</AlertDialog.Description>
      </AlertDialog.Header>
      {#if draft}
        <dl class="flex min-w-0 flex-col gap-1 rounded-md border p-3">
          <dt class="text-muted-foreground">Amount</dt>
          <dd class="font-mono wrap-anywhere">{draft.confirmation.amount}</dd>
        </dl>
        {#if draft.confirmation.warning}
          <Banner tone="warning">{draft.confirmation.warning}</Banner>
        {/if}
        {#if failure}
          <Banner tone="danger" title="Could not submit wallet operation">{errorMessage(failure)}</Banner>
        {/if}
      {/if}
      <AlertDialog.Footer>
        <AlertDialog.Cancel disabled={pending}>Cancel</AlertDialog.Cancel>
        <Button disabled={confirmDisabled} onclick={confirm}>
          {#if pending}
            <Spinner data-icon="inline-start" aria-hidden="true" />
          {/if}
          {draft?.confirmation.actionLabel ?? 'Confirm'}
        </Button>
      </AlertDialog.Footer>
    </AlertDialog.Content>
  </AlertDialog.Root>
{/if}
