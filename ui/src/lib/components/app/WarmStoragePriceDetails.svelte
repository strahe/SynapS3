<script lang="ts">
  import type { WarmStoragePriceList } from '@/api/client'
  import { formatTokenAmount } from '@/lib/utils'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import RelativeTime from '$lib/components/app/RelativeTime.svelte'

  let { price }: { price: WarmStoragePriceList } = $props()

  const rates = [
    ['storage_per_tib_per_month', 'Storage / TiB / month'],
    ['dataset_fee_per_month', 'Data set / month'],
    ['cdn_egress_per_tib', 'CDN egress / TiB'],
    ['cache_miss_egress_per_tib', 'Cache miss egress / TiB'],
  ] as const
  const fees = [
    ['create_data_set', 'Create data set'],
    ['add_pieces_base', 'Add pieces base'],
    ['add_pieces_per_piece', 'Add pieces / piece'],
    ['schedule_piece_removals', 'Schedule piece removals'],
    ['terminate', 'Terminate service'],
  ] as const
  const lockups = [
    ['lifecycle_reserve_target', 'Lifecycle reserve target'],
    ['replenish_threshold', 'Replenish threshold'],
    ['default_lockup_period', 'Default lockup period'],
    ['cdn_lockup_amount', 'CDN lockup amount'],
    ['cache_miss_lockup_amount', 'Cache miss lockup amount'],
    ['cdn_lockup_period', 'CDN lockup period'],
  ] as const

  function amount(key: string, value?: string) {
    if (key.includes('period')) return value ? `${value} epochs` : '—'
    return price.supported_token ? formatTokenAmount(value, 18, 'USDFC') : `${value ?? '—'} token base units`
  }
</script>

{#snippet rows(entries: readonly (readonly [string, string])[], source: Record<string, string>)}
  <dl class="grid gap-x-3 gap-y-1 @lg:grid-cols-2">
    {#each entries as [key, label] (key)}
      <div class="flex justify-between gap-2">
        <dt class="text-muted-foreground">{label}</dt>
        <dd class="min-w-0 text-right tabular-nums wrap-anywhere">{amount(key, source[key])}</dd>
      </div>
    {/each}
  </dl>
{/snippet}

<div class="@container flex min-w-0 flex-col gap-2 text-xs">
  <p class="text-muted-foreground">Warm Storage price list · checked <RelativeTime value={price.observed_at} /></p>
  <div class="flex min-w-0 flex-wrap items-center gap-1 text-muted-foreground">
    Payment token: {price.supported_token ? 'USDFC' : 'Unsupported token'}
    <CopyableValue label="Payment token" value={price.token} monospace maxLength={42} />
  </div>
  {#if !price.supported_token}
    <p class="text-destructive">Replacement is unavailable with this payment token.</p>
  {/if}
  <div>
    <p class="font-medium">Recurring rates</p>
    {@render rows(rates, price.rates)}
  </div>
  <details class="rounded-md border p-2">
    <summary class="cursor-pointer font-medium">Operation fees ({fees.length})</summary>
    <div class="pt-2">{@render rows(fees, price.fees)}</div>
  </details>
  <details class="rounded-md border p-2">
    <summary class="cursor-pointer font-medium">Lockups and periods ({lockups.length})</summary>
    <div class="pt-2">{@render rows(lockups, price.lockups)}</div>
  </details>
</div>
