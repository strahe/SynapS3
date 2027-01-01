<script lang="ts">
  import type { PaymentAccountData } from '@/api/client'
  import { fundedUntilCaption, fundedUntilTone, type WalletRunwayTone } from '@/lib/wallet-operations'
  import { cn, formatDuration, formatTokenAmount } from '$lib/utils'

  let { account, decimals }: { account: PaymentAccountData; decimals: number } = $props()
  const tones: Record<WalletRunwayTone, string> = {
    neutral: '',
    warning: 'text-status-warning',
    danger: 'text-destructive',
  }
  const runwayTone = $derived(tones[fundedUntilTone(account)])
  const runwayCaption = $derived(fundedUntilCaption(account))
  const runway = $derived(
    account.no_active_spend || account.runway_seconds == null
      ? '—'
      : formatDuration(Math.max(0, account.runway_seconds))
  )
  const fundedUntil = $derived(
    account.no_active_spend
      ? 'No active spend'
      : [
          account.funded_until_epoch ?? '—',
          account.funded_until_time && new Date(account.funded_until_time).toLocaleString(),
        ]
          .filter(Boolean)
          .join(' · ')
  )

  function amount(raw: string | null, suffix = 'USDFC') {
    return formatTokenAmount(raw, decimals, suffix)
  }
</script>

{#snippet metric(label: string, value: string, caption?: string, tone?: string)}
  <div class="min-w-0">
    <dt class="text-muted-foreground">{label}</dt>
    <dd class={cn('mt-1 truncate font-medium tabular-nums', tone)} title={value}>{value}</dd>
    {#if caption}
      <dd class={cn('mt-1', tone || 'text-muted-foreground')}>{caption}</dd>
    {/if}
  </div>
{/snippet}

<dl class="grid grid-cols-2 gap-4 lg:grid-cols-4">
  {@render metric('Total deposited', amount(account.funds))}
  {@render metric('Available', amount(account.available_funds), undefined, 'font-semibold')}
  {@render metric(
    'Withdrawable',
    amount(account.withdrawable_funds),
    account.no_active_spend ? undefined : 'Leaves 30 days of runway, where the low-funds warning starts'
  )}
  {@render metric('Locked', amount(account.lockup_current))}
  {@render metric('Runway', runway, runwayCaption, runwayTone)}
  {@render metric('Lock rate', amount(account.lockup_rate, 'USDFC/epoch'))}
  {@render metric('Daily spend', amount(account.lockup_rate_per_day, 'USDFC/day'))}
  {@render metric('Monthly spend', amount(account.lockup_rate_per_month, 'USDFC/month'))}
  <div class="col-span-2 min-w-0">
    <dt class="text-muted-foreground">Funded until epoch</dt>
    <dd class={cn('mt-1 flex flex-wrap items-center gap-2 font-medium tabular-nums', runwayTone)}>
      {fundedUntil}
      {#if runwayCaption}
        <span>{runwayCaption}</span>
      {/if}
    </dd>
  </div>
</dl>
