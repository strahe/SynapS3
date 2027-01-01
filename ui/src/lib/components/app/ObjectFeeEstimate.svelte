<script lang="ts">
  import { createQuery } from '@tanstack/svelte-query'
  import { objectFeeRange } from '@/lib/storage-cost'
  import { formatTokenAmount } from '@/lib/utils'
  import { queries } from '@/queries'

  let { copies }: { copies: number | null | undefined } = $props()

  const settings = createQuery(() => queries.settings())
  const price = createQuery(() => queries.warmStoragePriceList(copies != null))
  const range = $derived(
    copies != null && settings.data && price.data?.supported_token
      ? objectFeeRange(price.data.fees, copies, settings.data.config.worker.tasks.commit_max_pieces)
      : null
  )
</script>

{#if range}
  <p class="text-xs text-muted-foreground">
    Each nonempty object with new content costs {formatTokenAmount(range.min, 18)} to
    {formatTokenAmount(range.max, 18, 'USDFC')} in one-time fees with {copies}
    {copies === 1 ? 'replica' : 'replicas'}, on top of storage.
  </p>
{/if}
