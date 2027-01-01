export type StatusTone = 'success' | 'warning' | 'danger' | 'info' | 'neutral'

export function bucketStatusTone(status: string): StatusTone {
  switch (status) {
    case 'ready':
      return 'success'
    case 'provisioning':
    case 'deleting':
      return 'warning'
    case 'create_failed':
    case 'delete_failed':
      return 'danger'
    default:
      return 'neutral'
  }
}

export function taskStatusTone(status: string): StatusTone {
  switch (status) {
    case 'completed':
      return 'success'
    case 'queued':
    case 'scheduled':
      return 'warning'
    case 'running':
    case 'waiting':
      return 'info'
    case 'failed':
      return 'danger'
    default:
      return 'neutral'
  }
}
