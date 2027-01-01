<script lang="ts">
  import { Coins01Icon, FuelIcon, Wallet01Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon, type IconSvgElement } from '@hugeicons/svelte'
  import { createQuery, useQueryClient } from '@tanstack/svelte-query'
  import { href } from '@/app/router.svelte'
  import { errorMessage } from '@/lib/errors'
  import { invalidate, queries } from '@/queries'
  import Banner from '$lib/components/app/Banner.svelte'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import EmptyState from '$lib/components/app/EmptyState.svelte'
  import PageError from '$lib/components/app/PageError.svelte'
  import PageHeader from '$lib/components/app/PageHeader.svelte'
  import RefreshButton from '$lib/components/app/RefreshButton.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Card from '$lib/components/ui/card/index.js'
  import { Skeleton } from '$lib/components/ui/skeleton/index.js'
  import { cn, enumLabel, formatAttoFIL, formatTokenAmount } from '$lib/utils'
  import WalletOperations from './WalletOperations.svelte'
  import WalletPaymentAccount from './WalletPaymentAccount.svelte'

  const client = useQueryClient()
  const wallet = createQuery(() => queries.wallet())
  const data = $derived(wallet.data)
  const configured = $derived(!wallet.error && data?.configured ? data : undefined)
  const decimals = $derived(data?.contracts?.usdfc_decimals ?? 18)
  const failures = $derived(Object.entries(data?.partial_errors ?? {}))
  const labels: Record<string, string> = {
    usdfc_wallet_balance: 'USDFC balance',
    fil_gas_balance: 'FIL balance',
    usdfc_account: 'USDFC payment account',
  }

  function refresh() {
    invalidate(client, 'wallet', 'walletOperations')
    void client.invalidateQueries({ queryKey: ['filecoinReadiness'] }, { cancelRefetch: false })
  }
</script>

{#snippet identity(label: string, value: string | number | null | undefined, copy = false, wide = false)}
  <div class={cn('min-w-0', wide && 'col-span-2')}>
    <dt class="text-muted-foreground">{label}</dt>
    <dd class="mt-1 flex min-w-0 items-center">
      {#if copy && value}
        <CopyableValue {label} value={String(value)} monospace maxLength={36} />
      {:else if label === 'Network'}
        <StatusBadge tone="info">{value ?? '—'}</StatusBadge>
      {:else}
        <span class="truncate font-mono" title={String(value ?? '—')}>{value ?? '—'}</span>
      {/if}
    </dd>
  </div>
{/snippet}

{#snippet balance(title: string, amount: string, icon: IconSvgElement)}
  <div class="flex min-w-0 flex-col gap-1 rounded-md border p-3">
    <dt class="flex items-center gap-2 text-muted-foreground">
      <HugeiconsIcon {icon} size={15} aria-hidden="true" />
      {title}
    </dt>
    <dd class={cn('text-lg font-semibold wrap-anywhere tabular-nums', amount === '—' && 'text-muted-foreground')}>
      {amount}
    </dd>
  </div>
{/snippet}

<div class="flex min-w-0 flex-col gap-6 p-6">
  <PageHeader title="Wallet">
    {#snippet actions()}
      <RefreshButton onClick={refresh} refreshing={wallet.isFetching} />
    {/snippet}
  </PageHeader>
  {#if wallet.isLoading}
    {#each ['Account', 'USDFC payment account'] as title (title)}
      <Card.Root>
        <Card.Header><Card.Title>{title}</Card.Title></Card.Header>
        <Card.Content class="grid grid-cols-2 gap-3 lg:grid-cols-4" role="status" aria-label="Loading">
          <Skeleton class="h-16" />
          <Skeleton class="h-16" />
          <Skeleton class="h-16" />
          <Skeleton class="h-16" />
        </Card.Content>
      </Card.Root>
    {/each}
  {:else if wallet.error || !data}
    <PageError
      title="Could not load wallet"
      description={errorMessage(wallet.error)}
      onRetry={() => wallet.refetch()}
      retrying={wallet.isFetching}
    />
  {:else if !data.configured}
    <EmptyState
      title="Wallet not configured"
      description="Set the Filecoin private key in the configuration to enable wallet features."
    >
      {#snippet icon()}
        <HugeiconsIcon icon={Wallet01Icon} aria-hidden="true" />
      {/snippet}
      {#snippet action()}
        <Button variant="outline" size="sm" href={href('/settings', { tab: 'filecoin' })}>Open settings</Button>
      {/snippet}
    </EmptyState>
  {:else}
    {#if failures.length}
      <Banner tone="warning" title="Some wallet data could not be loaded">
        <div class="flex min-w-0 flex-col gap-1">
          {#each failures as [key, message] (key)}
            <div class="flex min-w-0 flex-wrap items-center gap-2">
              <span class="font-medium">{labels[key] ?? enumLabel(key)}</span>
              <CopyableValue label="Error details" value={message} maxLength={120} />
            </div>
          {/each}
        </div>
      </Banner>
    {/if}
    <Card.Root>
      <Card.Header><Card.Title>Account</Card.Title></Card.Header>
      <Card.Content class="flex min-w-0 flex-col gap-4">
        <dl class="grid grid-cols-2 gap-4 lg:grid-cols-6">
          {@render identity('Address', data.identity?.address, true, true)}
          {@render identity('Network', data.chain?.network)}
          {@render identity('Chain ID', data.chain?.chain_id)}
          {@render identity('Nonce', data.identity?.nonce)}
          {@render identity('Current epoch', data.chain?.current_epoch)}
        </dl>
        <dl class="grid gap-3 sm:grid-cols-2">
          {@render balance('FIL balance', formatAttoFIL(data.wallet_balances?.fil_gas), FuelIcon)}
          {@render balance(
            'USDFC balance',
            formatTokenAmount(data.wallet_balances?.usdfc, decimals, 'USDFC'),
            Coins01Icon
          )}
        </dl>
      </Card.Content>
    </Card.Root>
  {/if}
  <WalletPaymentAccount wallet={configured} {decimals} />
  <WalletOperations enabled={!!configured} {decimals} />
  {#if configured?.contracts}
    <Card.Root>
      <Card.Header><Card.Title>Contracts</Card.Title></Card.Header>
      <Card.Content>
        <dl class="grid gap-4 sm:grid-cols-2">
          {@render identity('Payments contract', configured.contracts.payments_address, true)}
          {@render identity('USDFC token', configured.contracts.usdfc_address, true)}
        </dl>
      </Card.Content>
    </Card.Root>
  {/if}
</div>
