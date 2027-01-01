<script lang="ts">
  import type { ProviderProfile } from '@/api/client'
  import { formatTokenAmount, timeAgo } from '@/lib/utils'
  import CopyableValue from './CopyableValue.svelte'

  let { profile, supportedTokenAddress }: { profile?: ProviderProfile; supportedTokenAddress?: string } = $props()

  const offering = $derived(profile?.registry_snapshot?.pdp_offering)
  const capabilities = $derived(Object.entries(offering?.extra_capabilities_hex ?? {}))
  const declaredPrice = $derived(offering?.storage_price_per_tib_per_day)
  const priceIsUSDFC = $derived(
    Boolean(
      supportedTokenAddress && offering?.payment_token_address?.toLowerCase() === supportedTokenAddress.toLowerCase()
    )
  )

  function tierStatus(listed: boolean, checkedAt?: string) {
    if (!checkedAt) return 'Unknown'
    return `${listed ? 'Yes' : 'No'} · checked ${timeAgo(checkedAt)}`
  }

  function pieceSize(raw?: string) {
    if (!raw || !/^\d+$/.test(raw)) return raw
    const bytes = BigInt(raw)
    for (const [size, unit] of [
      [1024n ** 4n, 'TiB'],
      [1024n ** 3n, 'GiB'],
      [1024n ** 2n, 'MiB'],
      [1024n, 'KiB'],
    ] as const) {
      if (bytes >= size && bytes % size === 0n) return `${raw} bytes (${bytes / size} ${unit})`
    }
    return `${raw} bytes`
  }
</script>

{#snippet value(label: string, raw?: string, copyable = false, display?: string)}
  <div class="min-w-0">
    <dt class="text-xs text-muted-foreground">{label}</dt>
    <dd class="wrap-anywhere">
      {#if copyable && raw}
        <CopyableValue {label} value={raw} displayValue={display} maxLength={30} />
      {:else}
        {raw || '—'}
      {/if}
    </dd>
  </div>
{/snippet}

{#if profile}
  <div class="@container flex flex-col gap-4 text-sm">
    <p class="text-xs text-muted-foreground">Registry declaration · checked {timeAgo(profile.last_success_at)}</p>
    {#if profile.description}
      <p>{profile.description}</p>
    {/if}
    <dl class="grid gap-x-8 gap-y-5 @xl:grid-cols-2">
      {@render value('Service provider', profile.service_provider_address, true)}
      {@render value('Payee', profile.payee_address, true)}
      {@render value('Declared service URL', profile.service_url, true)}
      {@render value('Declared location', offering?.location)}
      {@render value('Minimum piece size', pieceSize(offering?.min_piece_size_bytes))}
      {@render value('Maximum piece size', pieceSize(offering?.max_piece_size_bytes))}
      {@render value('Minimum proving period (epochs)', offering?.min_proving_period_epochs)}
      {@render value(
        'Declared storage price / TiB / day' + (priceIsUSDFC ? '' : ' (token base units)'),
        declaredPrice,
        priceIsUSDFC,
        priceIsUSDFC && declaredPrice ? formatTokenAmount(declaredPrice, 18, 'USDFC') : undefined
      )}
      {@render value('Declared payment token', offering?.payment_token_address, true)}
      {@render value('IPNI piece', offering ? (offering.ipni_piece ? 'Yes' : 'No') : undefined)}
      {@render value('IPNI IPFS', offering ? (offering.ipni_ipfs ? 'Yes' : 'No') : undefined)}
      {@render value('IPNI peer ID', offering?.ipni_peer_id, true)}
      {@render value('FWSS approved', tierStatus(profile.approved, profile.approved_checked_at))}
      {@render value('FWSS endorsed', tierStatus(profile.endorsed, profile.endorsed_checked_at))}
    </dl>
    {#if capabilities.length}
      <details class="text-xs text-muted-foreground">
        <summary>Additional Registry capabilities ({capabilities.length})</summary>
        <div class="mt-2 flex flex-col gap-1">
          {#each capabilities as [key, val] (key)}
            <div class="break-all">{key}: {val}</div>
          {/each}
        </div>
      </details>
    {/if}
  </div>
{:else}
  <div class="flex flex-col gap-2 text-sm text-muted-foreground">
    <p>Provider details have not been collected. Refresh this provider to check again.</p>
    <p>FWSS approved: Unknown · FWSS endorsed: Unknown</p>
  </div>
{/if}
