import type { ObjectState, ObjectStatus } from '../api/client'

export function replicaLabel(copyIndex: number) {
  return `Replica ${copyIndex + 1}`
}

export function transferMethodLabel(method?: string) {
  switch (method) {
    case 'ingress':
      return 'Ingress upload'
    case 'peer_pull':
      return 'Peer sync'
    case 'cache_restore':
      return 'From local cache'
    default:
      return method || '—'
  }
}

export function objectStatusLabel(status: ObjectStatus) {
  switch (status) {
    case 'success':
      return 'Success'
    case 'warning':
      return 'Warning'
    case 'unavailable':
      return 'Unavailable'
    case 'syncing':
      return 'Syncing'
    case 'uploading':
      return 'Uploading'
  }
}

export function objectStateLabel(
  state: ObjectState | undefined,
  status: ObjectStatus,
  progressPercent: number | null = null
) {
  if (status === 'unavailable' && state !== 'committing') return objectStatusLabel(status)
  switch (state) {
    case 'cached':
      return 'Stored in cache'
    case 'uploading':
      return progressPercent === null ? 'Uploading' : `Uploading to Filecoin ${progressPercent}%`
    case 'committing':
      return 'Submitting to Filecoin'
    case 'replicating':
      return 'Syncing replicas'
    case 'stored':
      // Distinct from a single replica's "Stored" so the object summary and the
      // per-copy rows stay tellable apart.
      return 'Stored on Filecoin'
    case 'empty':
      return 'Empty object'
    case 'failed':
      return 'Needs attention'
    default:
      return objectStatusLabel(status)
  }
}
