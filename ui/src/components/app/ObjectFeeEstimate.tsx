import { useSettings, useWarmStoragePriceList } from '@/hooks/queries'
import { objectFeeRange } from '@/lib/storage-cost'
import { formatTokenAmount } from '@/lib/utils'

export function ObjectFeeEstimate({ copies }: { copies: number | null | undefined }) {
  const { data: settings } = useSettings()
  const { data: price } = useWarmStoragePriceList(copies != null)
  if (copies == null || !settings || !price?.supported_token) return null
  const range = objectFeeRange(price.fees, copies, settings.config.worker.tasks.commit_max_pieces)
  if (!range) return null
  const fees = `${formatTokenAmount(range.min, 18)} to ${formatTokenAmount(range.max, 18, 'USDFC')}`
  return (
    <p className="text-sm text-muted-foreground">
      Each object with new content costs {fees} in one-time fees with {copies} {copies === 1 ? 'replica' : 'replicas'},
      on top of storage. Objects under 127 bytes are kept in the database and cost nothing.
    </p>
  )
}
