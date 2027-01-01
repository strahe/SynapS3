import type { TaskItem, TaskPolicy, TaskScope, TaskSubjectInfo, TaskSubjectProvider } from '../api/client'
import { APIError } from '../api/client'

export function taskRetryErrorMessage(error: unknown) {
  return error instanceof APIError && error.status === 409 ? error.message : 'Could not retry. Refresh and try again.'
}

import { providerDisplayName, providerRegistryLabel } from './provider-display'
import { replicaLabel } from './storage-status-labels'
import { formatBytes, formatTokenAmount } from './utils'

export type PendingTaskAction = (id: number | null) => 'retry' | 'acknowledge' | undefined

export function taskStatusesForScope(scope: TaskScope): TaskItem['status'][] {
  return scope === 'history' ? ['completed', 'failed', 'cancelled'] : ['pending', 'running', 'failed']
}

export const taskOperationLabels: Record<string, string> = {
  bucket_provision: 'Prepare bucket',
  upload_plan: 'Prepare upload',
  storage_dataset_ensure: 'Create data set',
  storage_transfer_plan: 'Prepare replica',
  storage_store: 'Upload data',
  storage_pull: 'Replicate data',
  storage_commit: 'Commit batch',
  storage_removal: 'Remove batch',
  provider_replacement_coordinate: 'Replace provider',
  cache_evict: 'Release cache',
  cache_reconcile_durability: 'Recheck cache release',
  storage_cleanup: 'Clean up deleted data',
  storage_dataset_retire: 'Terminate data set',
  wallet_operation: 'Wallet operation',
  provider_upload_speed_test: 'Test upload speed',
  cache_capacity_reconcile: 'Manage cache capacity',
  cache_local_reconcile: 'Maintain local cache',
  observability_refresh: 'Refresh storage health',
  approved_provider_refresh: 'Refresh approved providers',
  endorsed_provider_refresh: 'Refresh endorsed providers',
}

export function taskOperationLabel(type: string) {
  return taskOperationLabels[type] ?? 'Background operation'
}

const subjectLabels: Record<string, string> = {
  storage_content: 'Content',
  storage_copy: 'Replica',
  storage_data_set: 'Data set',
  bucket: 'Bucket',
  provider: 'Provider',
  storage_replacement: 'Replacement',
  wallet_operation: 'Wallet operation',
  storage_commit_request: 'Batch',
}

export function taskSubjectLabel(task: Pick<TaskItem, 'subject_type' | 'subject_key' | 'provider_identity'>) {
  if (task.subject_type === 'system') return 'System'
  if (!task.subject_type || !task.subject_key) return '—'
  if (task.subject_type === 'storage_commit_request') return 'Batch'
  if (task.subject_type === 'storage_removal_request') return 'Removal batch'
  if (task.subject_type === 'provider') return providerDisplayName(task.subject_key, task.provider_identity?.name)
  return `${subjectLabels[task.subject_type] ?? 'Resource'} #${task.subject_key}`
}

export function isTaskSubjectType(value: string): value is TaskSubjectInfo['subject_type'] {
  return Object.keys(subjectLabels).includes(value)
}

export function taskSystemDescription(type: string) {
  const descriptions: Record<string, string> = {
    cache_capacity_reconcile: 'Keeps local cache usage within its limit.',
    cache_local_reconcile: 'Checks cached files and removes unused upload data.',
    observability_refresh: 'Updates storage health information.',
    approved_provider_refresh: 'Updates approved providers.',
    endorsed_provider_refresh: 'Updates endorsed providers.',
  }
  return descriptions[type] ?? 'Runs maintenance for this node.'
}

export function taskDetailsView(
  task: Pick<TaskItem, 'status' | 'last_error' | 'status_message' | 'failure_reason' | 'retryable'>
) {
  if (task.failure_reason === 'pull_payment_terminated') {
    const action = task.retryable ? 'Retrying may start a new transfer.' : "See the bucket's Storage tab."
    return {
      value: `Could not replicate data. Data set payments ended. ${action}`,
      label: 'Task error',
      lastError: undefined,
    }
  }
  const failed = task.status === 'failed'
  const value = failed ? task.last_error || task.status_message : task.status_message
  return {
    value,
    label: failed && task.last_error ? 'Task error' : 'Task details',
    lastError: !failed && task.last_error !== value ? task.last_error : undefined,
  }
}

export function taskRetryPolicyView(
  task: Pick<TaskItem, 'status' | 'failure_reason' | 'wait_reason' | 'retry_count' | 'available_at'>,
  policy: TaskPolicy
) {
  const limit = policy.max_attempts
  const known = limit != null && Number.isInteger(limit) && limit >= 1
  const retryLimit = known ? limit - 1 : undefined
  const remaining = retryLimit === undefined ? undefined : Math.max(0, retryLimit - task.retry_count)
  let status: string
  if (remaining === undefined) {
    status = 'Unknown'
  } else if (retryLimit === 0) {
    status = 'Disabled'
  } else {
    status = `${remaining} remaining`
  }
  return {
    attemptLimit: known ? String(limit) : 'Unknown',
    retriesScheduled: retryLimit === undefined ? 'Unknown' : `${task.retry_count} / ${retryLimit}`,
    status,
    nextRetryAt:
      task.status === 'pending' && task.failure_reason && !task.wait_reason && task.retry_count > 0
        ? task.available_at
        : undefined,
  }
}

export function taskTook(task: Pick<TaskItem, 'status' | 'started_at' | 'finished_at'>) {
  if (task.status === 'pending' || task.status === 'running' || !task.started_at || !task.finished_at) return '—'
  const milliseconds = Date.parse(task.finished_at) - Date.parse(task.started_at)
  if (!Number.isFinite(milliseconds) || milliseconds < 0) return '—'
  if (milliseconds < 1000) return '<1s'
  const seconds = Math.floor(milliseconds / 1000)
  const units = [
    [86_400, 'd'],
    [3600, 'h'],
    [60, 'm'],
    [1, 's'],
  ] as const
  const index = units.findIndex(([size]) => seconds >= size)
  const unit = units[index]
  if (!unit) return '—'
  const [size, label] = unit
  const parts = [`${Math.floor(seconds / size)}${label}`]
  const next = units[index + 1]
  if (next) {
    const amount = Math.floor((seconds % size) / next[0])
    if (amount) parts.push(`${amount}${next[1]}`)
  }
  return parts.join(' ')
}

export interface TaskSubjectField {
  label: string
  value: string
  note?: string
}

function providerLabel(provider?: TaskSubjectProvider) {
  if (!provider) return 'Unavailable'
  const name = providerDisplayName(provider.id, provider.name)
  const registry = providerRegistryLabel(provider.id)
  return name === registry ? registry : `${name} (${registry})`
}

export function taskSubjectFields(info: TaskSubjectInfo): TaskSubjectField[] {
  const bucket = { label: 'Bucket', value: info.bucket || 'Unavailable' }
  const replica = info.copy_index === undefined ? 'Unavailable' : replicaLabel(info.copy_index)
  const provider = { label: 'Provider', value: providerLabel(info.provider) }
  const file: TaskSubjectField = {
    label: 'File',
    value: info.file?.key ?? 'File information unavailable',
    note: [
      info.file?.source === 'deleted' ? 'Deleted' : info.file?.source === 'historical' ? 'Historical version' : '',
      info.file?.other_versions
        ? `${info.file.other_versions} other linked version${info.file.other_versions === 1 ? '' : 's'}`
        : '',
    ]
      .filter(Boolean)
      .join(' · '),
  }
  const size = { label: 'Size', value: info.size === undefined ? 'Unavailable' : formatBytes(info.size) }
  switch (info.subject_type) {
    case 'storage_content':
      return [file, bucket, size]
    case 'storage_copy':
      return [file, bucket, size, { label: 'Replica / Provider', value: `${replica} · ${provider.value}` }]
    case 'storage_data_set':
      return [
        bucket,
        { label: 'Replica', value: replica },
        provider,
        { label: 'On-chain data set ID', value: info.data_set_id ?? 'Not available yet' },
      ]
    case 'bucket':
      return [{ label: 'Name', value: info.bucket || 'Unavailable' }]
    case 'provider':
      return [
        {
          label: 'Name',
          value: info.provider ? providerDisplayName(info.provider.id, info.provider.name) : 'Unavailable',
        },
        { label: 'Provider ID', value: info.provider?.id ?? info.subject_key },
        { label: 'Service address', value: info.provider?.service_url || 'Unavailable' },
      ]
    case 'storage_replacement':
      return [
        bucket,
        { label: 'Replica', value: replica },
        { label: 'From', value: providerLabel(info.source_provider) },
        { label: 'To', value: providerLabel(info.target_provider) },
      ]
    case 'wallet_operation': {
      const operation = info.wallet?.operation
      const labels: Record<string, string> = { fund: 'Fund account', withdraw: 'Withdraw', approve: 'Approve FWSS' }
      return [
        { label: 'Operation', value: labels[operation ?? ''] ?? 'Wallet operation' },
        operation === 'approve'
          ? { label: 'Authorized service', value: 'FWSS' }
          : { label: 'Amount', value: formatTokenAmount(info.wallet?.amount, 18, 'USDFC') },
      ]
    }
    case 'storage_commit_request':
      return [
        bucket,
        {
          label: 'Data set',
          value: info.local_data_set_id === undefined ? 'Unavailable' : `Local #${info.local_data_set_id}`,
          note: info.data_set_id === undefined ? undefined : `On-chain #${info.data_set_id}`,
        },
        { label: 'Replica / Provider', value: `${replica} · ${provider.value}` },
        { label: 'Contents', value: info.content_count === undefined ? 'Unavailable' : String(info.content_count) },
      ]
  }
}
