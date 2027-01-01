import type { ObservabilityFreshness, ObservabilityStatus } from '../api/client'
import type { StatusTone } from './status'
import { timeAgo } from './utils'

const statusTones: Record<ObservabilityStatus, StatusTone> = {
  available: 'success',
  degraded: 'warning',
  unavailable: 'danger',
  unknown: 'neutral',
}

export function observabilityStatusTone(status: ObservabilityStatus) {
  return statusTones[status]
}

export function freshnessLabel({ warnings, last_checked_at, stale }: ObservabilityFreshness) {
  if (warnings.includes('no_state_recorded')) return 'No state recorded'
  if (!last_checked_at) return stale ? 'Stale' : 'No state recorded'
  const checked = timeAgo(last_checked_at)
  return stale ? `Stale · ${checked}` : checked
}
