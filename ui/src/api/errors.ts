import type { SettingsData, SettingsFieldError } from './types'

export class RequestError extends Error {
  override name = 'RequestError'
}

export class APIError extends RequestError {
  readonly status: number
  readonly code?: string
  readonly fields: SettingsFieldError[]

  constructor(message: string, status: number, code?: string, fields: SettingsFieldError[] = []) {
    super(message)
    this.name = 'APIError'
    this.status = status
    this.code = code
    this.fields = fields
  }
}

export class UploadLimitError extends APIError {}

export class DeleteMarkerConflictError extends APIError {
  constructor(code?: string) {
    super('The object has changed. Review the current item in Trash.', 409, code)
  }
}

export const objectVersionAlreadyCurrentCode = 'object_version_already_current'
export const s3UserOwnsBucketsMessage = "Transfer this user's buckets before deleting it."

export function uploadSizeError(maxSize?: number) {
  return maxSize == null
    ? 'File too large. Choose a smaller file.'
    : `File too large. Choose a file no larger than ${maxSize} bytes.`
}

const fallback = 'Could not complete the request. Please try again.'
const bucketNameMessage = 'Use 3 to 63 lowercase letters, digits or hyphens. Start and end with a letter or digit.'
const keyTooLongReason = 'object key exceeds 1024 UTF-8 bytes'

const codeMessages = new Map([
  [objectVersionAlreadyCurrentCode, 'The selected version is already current.'],
  ['price_list_changed', 'Prices have changed. Review the updated prices before confirming.'],
  ['price_list_unavailable', 'Prices are unavailable. Try again later.'],
  ['unsupported_price_token', 'The payment token in this price list is not supported.'],
  ['required_provider_unavailable', 'Choose a provider that meets the configured requirement.'],
  ['no_eligible_provider', 'Refresh providers or choose a provider manually.'],
  ['replacement_target_unavailable', 'Choose an available provider with a successful upload speed test.'],
  ['replacement_source_outcome_unknown', 'Check the storage setup task before replacing this provider.'],
  ['replacement_not_retryable', 'This replacement cannot be retried in its current state.'],
  ['task_retry_unsupported', 'Retry is unavailable for this task.'],
])

const knownReasons = new Map([
  [
    'minimum_durable_copies cannot exceed the effective replica target',
    'The cache release threshold cannot exceed the replica target.',
  ],
  ['bucket already exists', 'A bucket with this name already exists.'],
  ['invalid bucket name', bucketNameMessage],
  [
    'invalid bucket name: must be 3-63 lowercase alphanumeric characters or hyphens, cannot start or end with a hyphen',
    bucketNameMessage,
  ],
  [keyTooLongReason, 'Shorten the folder path or file name. The full object key must be at most 1024 UTF-8 bytes.'],
  ['S3 owner not found', 'Choose an existing S3 user as the owner.'],
  ['S3 user not found', 'This S3 user no longer exists. Refresh the user list.'],
  ['S3 user name already exists', 'An S3 user with this name already exists.'],
  [
    'S3 user name must be at most 128 characters and contain no control characters',
    'Use a name of at most 128 characters without control characters.',
  ],
  [
    'object versions changed; refresh and confirm the restore again',
    'Object versions changed. Refresh and confirm the restore again.',
  ],
  ['deleted object not found', 'This object is no longer in Trash.'],
  ['restorable object not found', 'This object is no longer available to restore.'],
  ['too many failed login attempts', 'Too many failed sign-in attempts. Try again later.'],
  ['amount is too large', 'Enter a smaller amount.'],
  ['wallet is not configured', 'Configure the wallet before continuing.'],
  ['cache capacity exceeded', 'The local cache is full. Please retry later.'],
])

const operatorNotices = new Set([
  'The local cache is full. Please retry later.',
  'The bucket is still being prepared. Please retry shortly.',
  'The same data is still being removed after an earlier delete. Please retry shortly.',
  'Storage work for this version is still in progress or awaiting Filecoin confirmation. Check the related task, then try again.',
  'Storage work for one or more versions is still in progress or awaiting Filecoin confirmation. Check the related tasks, then try again.',
  'Object has been deleted.',
  'Provider replacement is in progress.',
  'Previous transfer needs recovery.',
  'No available source.',
  'Filecoin storage is unavailable.',
  'A newer replacement has taken over this replica.',
  'That provider already stores a replica of this bucket.',
  'Storage setup has ended. Choose another provider for the original replica.',
  'This replacement no longer has a current replica. Check its storage setup.',
  'Storage setup stopped. Check its task before retrying the replacement.',
  'Restore the original wallet and network before replacing this provider.',
  'Could not select this provider. A successful upload speed test is required.',
  "This batch can't be submitted now. Refresh to see its current state.",
  'Service is busy. Try again.',
])

const validationLabels = new Map([
  ['server.max_connections', 'Max connections'],
  ['filecoin.observability.concurrency', 'Observability concurrency'],
  ['cache.lru_high_watermark_percent', 'LRU high watermark (%)'],
  ['cache.lru_low_watermark_percent', 'LRU low watermark (%)'],
  ['worker.tasks.concurrency', 'Task concurrency'],
  ['worker.tasks.lease_duration', 'Task lease duration'],
  ['worker.tasks.poll_interval', 'Task poll interval'],
  ['worker.tasks.commit_max_backlog', 'Batch backlog'],
  ['worker.tasks.commit_max_pieces', 'Batch size'],
])

export function formatValidationMessage(message: string) {
  return message.replace(/\b(?:\w+\.)+\w+\b/g, (path) => validationLabels.get(path) ?? path)
}

function validationFields(fields: unknown): SettingsFieldError[] {
  if (!Array.isArray(fields)) return []
  return fields
    .filter(
      (item): item is SettingsFieldError =>
        typeof item?.field === 'string' && typeof item.message === 'string' && item.message.length > 0
    )
    .map(({ field, message }) => ({ field, message: formatValidationMessage(message) }))
}

function validationSummary(fields: SettingsFieldError[], metadata?: SettingsData['metadata']) {
  return fields
    .map(({ field, message }) => {
      const name = field.slice(field.lastIndexOf('.') + 1).replaceAll('_', ' ')
      const label =
        metadata?.[field]?.label ?? validationLabels.get(field) ?? name.charAt(0).toUpperCase() + name.slice(1)
      return `${label}: ${message}`
    })
    .join('\n')
}

export function settingsErrorMessage(error: unknown, metadata?: SettingsData['metadata']) {
  if (error instanceof APIError && error.fields.length) return validationSummary(error.fields, metadata)
  return error instanceof RequestError ? error.message : 'Please try again.'
}

export function responseError(status: number, data: unknown, upload?: { maxObjectSize?: number }) {
  const body = data as { error?: unknown; code?: unknown; fields?: unknown } | null
  const reason = typeof body?.error === 'string' ? body.error : ''
  const code = typeof body?.code === 'string' ? body.code : undefined
  if (upload && status === 413) {
    const limit = reason.startsWith('EntityTooLarge:') ? upload.maxObjectSize : undefined
    return new UploadLimitError(uploadSizeError(limit), status, code)
  }
  if (status === 401) {
    const message =
      reason === 'invalid admin credentials' ? 'Check your username and password.' : 'Sign in again to continue.'
    return new APIError(message, status, code)
  }
  if (status === 403) return new APIError('This action is not allowed. Refresh and try again.', status, code)
  if (
    status === 409 &&
    (reason === 'delete marker is no longer current' || reason === 'deleted object cannot be permanently deleted')
  ) {
    return new DeleteMarkerConflictError(code)
  }
  if (status === 400 && reason === 'invalid settings') {
    const fields = validationFields(body?.fields)
    const description = validationSummary(fields)
    return new APIError(description || 'Review your settings and try again.', status, code, fields)
  }
  if (status === 409 && /^S3 user owns [1-9]\d* bucket\(s\); transfer bucket ownership before deleting$/.test(reason)) {
    return new APIError(s3UserOwnsBucketsMessage, status, code)
  }
  if (operatorNotices.has(reason)) return new APIError(reason, status, code)
  const message = codeMessages.get(code ?? '') ?? knownReasons.get(reason) ?? fallback
  if (upload && status === 400 && reason === keyTooLongReason) return new UploadLimitError(message, status, code)
  return new APIError(message, status, code)
}
