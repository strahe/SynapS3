export type ProviderSelectionStrategy = 'distribution' | 'speed'
export type AnchorProviderTier = 'approved' | 'endorsed' | 'none'

const BASE = '/api/v1'
const csrfHeader = 'X-SynapS3-CSRF'

let adminCSRFToken = ''
let adminAuthEpoch = 0
const authInvalidationListeners = new Set<() => void>()

export class APIError extends Error {
  readonly status: number
  readonly code?: string

  constructor(message: string, status: number, code?: string) {
    super(message)
    this.name = 'APIError'
    this.status = status
    this.code = code
  }
}

export const internalRootOwnerAccessKey = '__internal_root__'
export const objectVersionAlreadyCurrentCode = 'object_version_already_current'
export const minFOCUploadSize = 127
export const maxFOCUploadSize = 1_065_353_216

function uploadSizeError(maxSize?: number) {
  return maxSize == null
    ? 'File too large. Choose a smaller file.'
    : `File too large. Choose a file no larger than ${maxSize} bytes.`
}

export function validateFOCUploadSize(size: number, maxSize: number = maxFOCUploadSize) {
  return size > maxSize ? uploadSizeError(maxSize) : null
}

export interface AuthSession {
  username: string
  csrf_token: string
  expires_at: string
  refresh_after: string
}

export function setAdminCSRFToken(token: string) {
  adminAuthEpoch++
  adminCSRFToken = token
}

export function getAdminAuthEpoch() {
  return adminAuthEpoch
}

function checkAuthEpoch(epoch: number, signal?: AbortSignal | null) {
  if (epoch !== adminAuthEpoch || signal?.aborted) {
    throw new DOMException('Authentication changed', 'AbortError')
  }
}

function storeAuthSession(session: AuthSession, epoch: number, signal?: AbortSignal | null) {
  checkAuthEpoch(epoch, signal)
  adminCSRFToken = session.csrf_token
  return session
}

export function addAuthInvalidationListener(listener: () => void) {
  authInvalidationListeners.add(listener)
  return () => {
    authInvalidationListeners.delete(listener)
  }
}

function notifyAuthInvalidated() {
  for (const listener of authInvalidationListeners) {
    listener()
  }
}

async function fetchJSON<T>(
  path: string,
  init?: RequestInit,
  options?: { invalidateOnUnauthorized?: boolean; expectedStatus?: number }
): Promise<T> {
  const epoch = adminAuthEpoch
  const headers = new Headers(init?.headers)
  if (init?.body !== undefined && !headers.has('Content-Type')) {
    headers.set('Content-Type', 'application/json')
  }
  const method = init?.method?.toUpperCase() ?? 'GET'
  if (!['GET', 'HEAD', 'OPTIONS'].includes(method) && adminCSRFToken && !headers.has(csrfHeader)) {
    headers.set(csrfHeader, adminCSRFToken)
  }

  const res = await fetch(`${BASE}${path}`, {
    ...init,
    credentials: 'same-origin',
    headers,
  })
  checkAuthEpoch(epoch, init?.signal)
  if (res.status === 401 && options?.invalidateOnUnauthorized !== false) {
    setAdminCSRFToken('')
    notifyAuthInvalidated()
  }
  if (!res.ok || (options?.expectedStatus !== undefined && res.status !== options.expectedStatus)) {
    const errorEpoch = adminAuthEpoch
    const body = await res.json().catch(() => ({}) as Record<string, unknown>)
    checkAuthEpoch(errorEpoch, init?.signal)
    const errorBody = body as { error?: string; code?: string; fields?: SettingsFieldError[] }
    const fieldText = Array.isArray(errorBody.fields)
      ? errorBody.fields.map((field) => `${field.field}: ${field.message}`).join(', ')
      : ''
    throw new APIError(
      [errorBody.error || `API error: ${res.status}`, fieldText].filter(Boolean).join(' - '),
      res.status,
      errorBody.code
    )
  }
  if (res.status === 204) return undefined as T
  const data = (await res.json()) as T
  checkAuthEpoch(epoch, init?.signal)
  return data
}

type APIRequestOptions = Pick<RequestInit, 'signal'>

export interface OverviewData {
  buckets: { total: number; by_status: Record<string, number> }
  objects: {
    total: number
    total_size_bytes: number
    by_state: Record<string, number>
    attention: { needs_attention: number; unavailable: number }
  }
  tasks: {
    by_status: Record<string, number>
    attention: { failed: number; storage_confirmations: number }
    active_pipeline: Array<{ operation: string; by_status: Record<string, number>; total: number }>
  }
  cache: { used_bytes: number; max_bytes: number }
  workers: Record<string, boolean>
  system: { version: string; commit: string; build_date: string; uptime_seconds: number }
  filecoin_storage_health: OverviewFilecoinStorageHealth
}

export type MonitoringStatus = 'ready' | 'collecting' | 'unavailable'

export interface MonitoringPoint {
  at: string
  cpu_cores: number | null
  rss_bytes: number | null
  client_upload_bytes_per_second: number | null
  client_download_bytes_per_second: number | null
  storage_upload_bytes_per_second: number | null
  storage_download_bytes_per_second: number | null
  gap_before: boolean
}

export interface MonitoringData {
  instance_id: string
  started_at: string
  window_start: string
  window_end: string
  snapshot_at: string
  sampled_at: string | null
  interval_seconds: number
  retention_seconds: number
  status: { cpu: MonitoringStatus; rss: MonitoringStatus; traffic: MonitoringStatus }
  totals: {
    client: { upload_bytes: string; download_bytes: string }
    storage: { upload_bytes: string; download_bytes: string }
  }
  points: MonitoringPoint[]
}

export type ObservabilitySignalLevel = 'ok' | 'warning' | 'blocking'
export type ObservabilityStatus = 'available' | 'degraded' | 'unavailable' | 'unknown'

export interface ObservabilitySummary {
  total: number
  available: number
  degraded: number
  unavailable: number
  unknown: number
}

export interface ObservabilityFreshness {
  last_checked_at?: string
  stale: boolean
  warnings: string[]
}

export interface ObservabilitySummarySignal {
  level: ObservabilitySignalLevel
  freshness: ObservabilityFreshness
}

export interface ObservabilitySignal {
  status: ObservabilityStatus
  level: ObservabilitySignalLevel
  reason_codes: string[]
  last_error?: string
  freshness: ObservabilityFreshness
}

export interface ObservabilityProviderFacts {
  provider_id: string
  active?: boolean
  has_pdp?: boolean
  service_url?: string
  health_status?: string
}

export interface ProviderUploadSpeedEligibility {
  upload_speed_testable?: boolean
  upload_speed_unavailable_reason?: string
}

export interface ObservabilityProviderObservation extends ProviderUploadSpeedEligibility {
  facts: ObservabilityProviderFacts
  signal: ObservabilitySignal
  upload_speed_test?: ProviderUploadSpeedTest
  provider_profile?: ProviderProfile
}

export interface ProviderUploadSpeedTest {
  retry_unavailable_reason?: string
  retryable?: boolean
  retry_task_id?: number | null
  state: 'testing' | 'succeeded' | 'failed' | 'stale'
  sample_bytes: number
  duration_ms?: number
  bytes_per_second?: number
  tested_at?: string
  failure_code?: string
  last_success?: {
    sample_bytes: number
    duration_ms: number
    bytes_per_second: number
    tested_at: string
  }
}

export interface UploadSpeedCounts {
  total: number
  succeeded: number
  failed: number
  testing: number
  untested: number
}

export interface UploadSpeedSummary {
  auto_scope: UploadSpeedAutoScope
  trusted: UploadSpeedCounts
  other: UploadSpeedCounts
  selectable_providers: number
  required_copies: number
  ready: boolean
  can_provision_default: boolean
  can_test_remaining: boolean
}

export interface ObservabilityDataSetFacts {
  local_data_set_id: number
  bucket_id: number
  bucket_name: string
  copy_index: number
  provider_id: string
  chain_data_set_id?: string
  client_data_set_id?: string
  local_status: string
  active_piece_count?: number
  has_active_pieces?: boolean
}

export interface ObservabilityDataSetObservation {
  facts: ObservabilityDataSetFacts
  signal: ObservabilitySignal
}

export interface OverviewFilecoinStorageHealthSection {
  summary: ObservabilitySummary
  summary_signal: ObservabilitySummarySignal
}

export interface OverviewFilecoinStorageHealth {
  level: ObservabilitySignalLevel
  providers: OverviewFilecoinStorageHealthSection | null
  data_sets: OverviewFilecoinStorageHealthSection | null
  partial_errors: Record<string, string>
}

export type BucketStatus = 'provisioning' | 'ready'

export interface BucketItem {
  id: number
  name: string
  owner_access_key: string | null
  default_copies: number
  minimum_durable_copies: number
  provider_selection_strategy: ProviderSelectionStrategy
  encrypted: boolean
  max_object_size: number
  status: BucketStatus
  setup_message?: string
  object_count: number
  total_size_bytes: number
  storage_health: BucketStorageHealthSummary
  created_at: string
}

export interface StorageDataSetSummary {
  tx_hash: string | null
  confirmed_tx_hash: string | null
  id: number
  bucket_id: number
  bucket_name?: string
  copy_index: number
  generation: number
  is_current: boolean
  /** Server admission includes slot ownership, creation outcome, and active replacements. */
  replaceable: boolean
  replacement_blocked_reason?: string
  /** Includes refused targets abandoned when this replica chooses another provider. */
  replacement_has_late_service_risk?: boolean
  setup_error?: string
  provider_id: string
  provider_identity?: ProviderIdentity
  upload_speed_test?: ProviderUploadSpeedTest
  upload_speed_unavailable_reason?: string
  data_set_id?: string
  client_data_set_id?: string
  status: string
  created_by_content_id?: number
  committed_copies: number
  readable_copies: number
  physical_bytes: number
  referenced_version_count: number
  current_version_count: number
  created_at: string
  updated_at: string
  storage_health?: DataSetStorageHealthInfo
}

export type StorageHealthStatus = ObservabilityStatus
export type CopyHealthStatus = ObservabilityStatus

export interface DataSetStorageHealthInfo {
  status: StorageHealthStatus
  reason_codes: string[] | null
  active_piece_count?: number
  has_active_pieces?: boolean
  last_checked_at?: string
  last_error?: string
  stale: boolean
}

export interface BucketStorageHealthSummary {
  status: StorageHealthStatus
  reason_codes: string[]
  stale: boolean
  last_checked_at?: string
  last_error?: string
  abnormal_data_sets: number
  affected_versions_capped: number
  affected_versions_cap: number
  affected_versions_exceeds_cap: boolean
}

export interface CopyHealthInfo {
  status: CopyHealthStatus
  reason_codes: string[]
  stale: boolean
  last_checked_at?: string
  last_error?: string
}

export interface CopyHealthSummary extends CopyHealthInfo {
  total_objects: number
  unhealthy_objects: number
  requested_copies: number
  readable_copies: number
  pending_copies: number
  failed_copies: number
  unknown_copies: number
}

export interface ObservabilityListResponse<T> {
  items: T[]
  summary: ObservabilitySummary
  summary_signal: ObservabilitySummarySignal
  total: number
  limit: number
  offset: number
}

export interface ObservabilityDataSetListResponse extends ObservabilityListResponse<ObservabilityDataSetObservation> {
  /** Stopped storage confirmations, by local data set ID. */
  storage_confirmations_by_data_set?: Record<string, number>
}

export interface ObservabilityListParams {
  status?: ObservabilityStatus | ''
  provider_id?: string
  bucket?: string
  bucket_id?: number
  limit?: number
  offset?: number
}

export interface BucketDetail extends BucketItem {
  updated_at: string
  versioning_status: string
  versioning_enforced: boolean
  data_sets: StorageDataSetSummary[]
  /** Full replacement history for this bucket, newest first. */
  replacements: ProviderReplacement[]
}

export type ProviderReplacementStatus =
  | 'preparing_target'
  | 'migrating'
  | 'waiting'
  | 'retiring'
  | 'cleanup_attention'
  | 'failed'
  | 'completed'
  | 'superseded'

export interface ProviderReplacementTermination {
  tx_hash: string | null
  confirmed_tx_hash: string | null
  receipt_status: 0 | 1 | null
  attempt_no: number | null
  epoch: number | null
  attempts: ProviderReplacementTerminationAttempt[]
}

export interface ProviderReplacementTerminationAttempt {
  id: number
  attempt_no: number
  task_id: number | null
  attempted_at: string | null
  tx_hash: string | null
  confirmed_tx_hash: string | null
  receipt_status: 0 | 1 | null
  unsent_at: string | null
}

export interface ProviderReplacementDataSet {
  termination: ProviderReplacementTermination | null
  tx_hash: string | null
  confirmed_tx_hash: string | null
  id: number
  generation: number
  is_current: boolean
  status: string
  provider_id: string
  data_set_id: string | null
  provider_identity?: ProviderIdentity
}

export interface ProviderReplacement {
  retry_unavailable_reason?: string
  retry_warning?: string
  retirement_attention?: boolean
  id: number
  bucket_name: string
  copy_index: number
  status: ProviderReplacementStatus
  wait_reason?: string
  wait_message?: string
  failure_reason?: 'target_in_use' | 'target_rejected'
  retryable?: boolean
  retry_task_id?: number | null
  selection_mode: 'automatic' | 'manual'
  source: ProviderReplacementDataSet
  target: ProviderReplacementDataSet
  /** Progress counts unique stored content, not object versions. */
  items_total: number
  items_copied: number
  progress: ProviderReplacementProgress
  last_error: string | null
  termination_epoch: number | null
  created_at: string
  updated_at: string
}

export interface ProviderReplacementProgress {
  scope: 'provider_replacement'
  phase: 'prepare' | 'migrate' | 'retire' | 'none'
  seeding_complete: boolean
  items_total: number
  items_processed: number
  items_copied: number
  items_no_longer_needed: number
  items_pending: number
  items_active: number
  items_attention: number
  items_retrying: number
  items_waiting_source: number
  items_failed: number
  percent?: number
  next_retry_at?: string
}

export interface BucketMutationResponse {
  id: number
  name: string
  owner_access_key: string | null
  default_copies: number
  minimum_durable_copies: number
  provider_selection_strategy: ProviderSelectionStrategy
  encrypted: boolean
  max_object_size: number
  status: string
}

export interface ObjectLocation {
  cache: boolean
  filecoin: boolean
  database: boolean
}

export type ObjectStatus = 'uploading' | 'syncing' | 'success' | 'warning' | 'unavailable'
export type ObjectState = 'cached' | 'uploading' | 'committing' | 'replicating' | 'stored' | 'failed' | 'database'
export interface UploadTransferProgress {
  scope: 'ingress_store' | 'cache_restore_store'
  attempt: number
  uploaded_bytes: number
  total_bytes: number
  percent?: number
  done: boolean
  updated_at: string
}

export type TaskProgress = UploadTransferProgress | ProviderReplacementProgress

export interface ObjectItem {
  id: number
  key: string
  current_version_id: string
  size: number
  state: ObjectState
  status: ObjectStatus
  progress?: UploadTransferProgress
  location: ObjectLocation
  content_type: string
  etag: string
  piece_cid?: string
  created_at: string
  updated_at: string
}

export interface ObjectFolderItem {
  name: string
  prefix: string
}

export interface ObjectListResponse {
  folders: ObjectFolderItem[]
  objects: ObjectItem[]
  has_more: boolean
  next_marker?: string
}

export interface ObjectDeleteMarkerResponse {
  key: string
  delete_marker_version_id: string
  deleted_at: string
}

export interface ObjectUploadResponse {
  key: string
  version_id: string
  etag: string
  size: number
  content_type: string
}

export interface ObjectUploadClientProgress {
  loaded: number
  total: number
  percent: number
}

export interface DeletedObjectItem {
  key: string
  delete_marker_version_id: string
  deleted_at: string
  restore_version_id: string
  restore_size: number
  restore_content_type: string
  restore_etag: string
}

export interface DeletedObjectListResponse {
  objects: DeletedObjectItem[]
  has_more: boolean
  next_marker?: string
}

export interface RestoreObjectResponse {
  key: string
  restored_version_id: string
}

export interface RestoreObjectVersionResponse {
  key: string
  source_version_id: string
  version_id: string
}

export interface PermanentDeleteObjectResponse {
  key: string
  version_id: string
  cache_release: string
  storage_cleanup_task_id?: number
}

export interface PermanentDeleteDeletedObjectResponse {
  key: string
  delete_marker_version_id: string
  data_versions_deleted: number
  delete_markers_deleted: number
  cache_cleanup_failed_count: number
  storage_cleanup_task_ids: number[]
}

export interface ObjectVersionItem {
  version_id: string
  key: string
  size: number
  state: ObjectState
  status: ObjectStatus
  is_delete_marker: boolean
  progress?: UploadTransferProgress
  location: ObjectLocation
  content_type: string
  etag: string
  piece_cid?: string
  created_at: string
  updated_at: string
  is_current: boolean
}

export interface ObjectVersionListResponse {
  versions: ObjectVersionItem[]
  has_more: boolean
  current_version_id?: string
  next_version_marker?: string
}

export interface BucketStorageRiskDataSet {
  local_data_set_id: number
  bucket_id: number
  copy_index: number
  provider_id: string
  provider_identity?: ProviderIdentity
  data_set_id?: string
  client_data_set_id?: string
  local_status: string
  storage_health: DataSetStorageHealthInfo
}

export interface BucketStorageRiskVersion {
  key: string
  version_id: string
  size: number
  state: ObjectState
  is_current: boolean
  in_cache: boolean
  content_type: string
  etag: string
  created_at: string
  updated_at: string
  readable_alternative_count: number
  has_readable_alternative: boolean
  risk_data_sets: BucketStorageRiskDataSet[]
}

export interface BucketStorageRiskVersionsResponse {
  versions: BucketStorageRiskVersion[]
  has_more: boolean
  next_key_marker?: string
  next_version_marker?: string
  next_created_at_marker?: string
  stale_before: string
}

export interface ObjectStatusDetail {
  version_id: string
  state: ObjectState
  status: ObjectStatus
  progress?: UploadTransferProgress
  message?: string
  updated_at: string
}

export type ObjectUploadCopyStatus = 'pending' | 'piece_ready' | 'committing' | 'committed' | 'failed'

export type StorageCommitAttentionCode = 'submission_mismatch' | 'data_set_unavailable' | 'confirmation_timeout'

/** One provider offered for a replacement, with why it cannot be chosen. */
export interface ReplacementProviderCandidate extends ProviderUploadSpeedEligibility {
  provider_id: string
  manual_selectable: boolean
  manual_block_reason?: string
  approved_fresh: boolean
  previously_used: boolean
  /** Set while automatic selection skips the provider for refusing to set up storage. */
  creation_refused_at?: string
  provider_identity?: ProviderIdentity
  provider_profile?: ProviderProfile
  observation?: ObservabilityProviderObservation
  upload_speed_test?: ProviderUploadSpeedTest
}

export interface ProviderProfile {
  provider_id: string
  name: string
  description: string
  service_provider_address: string
  payee_address: string
  active: boolean
  service_url: string
  registry_snapshot: {
    version: number
    pdp_offering: null | {
      min_piece_size_bytes: string
      max_piece_size_bytes: string
      storage_price_per_tib_per_day: string
      min_proving_period_epochs: string
      location: string
      payment_token_address: string
      ipni_piece: boolean
      ipni_ipfs: boolean
      ipni_peer_id: string
      extra_capabilities_hex: Record<string, string>
    }
  }
  last_success_at: string
  approved: boolean
  approved_checked_at?: string
  endorsed: boolean
  endorsed_checked_at?: string
}

export interface ProviderTierRefreshResult {
  approved_result: { success: boolean; attempted_at: string; checked_at?: string; error?: string }
  endorsed_result: { success: boolean; attempted_at: string; checked_at?: string; error?: string }
}

export interface WarmStoragePriceList {
  chain_id: number
  fwss_address: string
  token: string
  supported_token: boolean
  rates: Record<string, string>
  fees: Record<string, string>
  lockups: Record<string, string>
  observed_at: string
  fingerprint: string
}

export interface ProviderIdentity {
  registry_provider_id: string
  name?: string
  description?: string
  service_provider_address?: string
  payee_address?: string
  filecoin_address?: string
  filecoin_actor_id?: string
  service_url?: string
  location?: string
  extra_capabilities?: Record<string, string>
}

export interface ObjectProvenanceCopy {
  tx_hash: string | null
  confirmed_tx_hash: string | null
  copy_id: number
  last_error?: string
  retryable: boolean
  retry_task_id: number | null
  retry_unavailable_reason?: string
  copy_index: number
  status: ObjectUploadCopyStatus
  health: CopyHealthInfo
  provider_id?: string
  provider_identity?: ProviderIdentity
  data_set_id?: string
  piece_id?: string
  transfer_method: string
  progress?: UploadTransferProgress
  retrieval_url?: string
  is_new_data_set: boolean
  attention_code?: string
  attention_at?: string
  submit_error?: string
}

export interface ObjectProvenance {
  version_id: string
  state: ObjectState
  status: ObjectStatus
  progress?: UploadTransferProgress
  piece_cid?: string
  requested_copies: number
  success_copies: number
  copy_health: CopyHealthSummary
  copies: ObjectProvenanceCopy[]
  updated_at: string
}

export type CommitBatchStatus = 'collecting' | 'ready' | 'submitted' | 'confirmed' | 'abandoned'

export interface CommitBatch {
  request_id: string
  status: CommitBatchStatus
  bucket_name: string
  provider_id: string
  provider_name: string | null
  data_set_id: string | null
  data_set_row_id: number
  member_count: number
  max_pieces: number
  total_bytes: number | null
  oldest_ready_at: string | null
  collection_deadline: string | null
  seal_requested_at: string | null
  sealed_at: string | null
  submitted_at: string | null
  confirmed_at: string | null
  created_at: string
  can_seal: boolean
  task_id: number | null
  task_status: TaskItem['status'] | null
  status_message: string | null
  last_error: string | null
  tx_hash: string | null
  confirmed_tx_hash: string | null
  task?: TaskItem
}

export interface CommitBatchListResponse {
  batches: CommitBatch[]
  next_cursor?: string
}

export interface CommitBatchDetails extends CommitBatch {
  members: {
    content_id: number
    piece_cid: string
    size: number | null
    file: { key: string; source: 'current' | 'historical' | 'deleted'; other_versions: number } | null
  }[]
}

export type TaskScope = 'work' | 'history'

export interface TaskItem {
  id: number
  type: string
  operation: string
  status: 'pending' | 'running' | 'completed' | 'failed' | 'cancelled'
  presentation_status: 'queued' | 'scheduled' | 'waiting' | 'running' | 'completed' | 'failed' | 'cancelled'
  subject_type?: string
  subject_key?: string
  provider_identity?: ProviderIdentity
  retry_of_task_id: number | null
  superseded_at?: string
  retry_count: number
  max_attempts: number | null
  retryable: boolean
  retry_warning?: string
  retry_unavailable_reason?: string
  retry_task_id: number | null
  acknowledgeable: boolean
  last_error?: string
  status_message?: string
  wait_reason?: string
  failure_reason?: string
  available_at: string
  started_at?: string
  finished_at?: string
  acknowledged_at?: string
  created_at: string
  updated_at: string
  storage_confirmation?: TaskStorageConfirmation
  removal_batch?: TaskRemovalBatch
}

export interface TaskRemovalBatch {
  request_id: string
  status: string
  attention_code?: string
  attention_at?: string
  provider_id: string
  provider_identity?: ProviderIdentity
  data_set_id?: string
  piece_count: number
  tx_hash?: string
  last_error?: string
}

export interface TaskPolicy {
  max_attempts: number | null
  initial_delay: string
  maximum_delay: string
  multiplier: number
  jitter: number
  invocation_timeout: string
  observation_window: string
  observation_interval?: string
  wait_interval?: string
  resend_backoff?: {
    initial_delay: string
    maximum_delay: string
    multiplier: number
    jitter: number
  }
}

export interface TaskDetail {
  task: TaskItem
  policy: TaskPolicy | null
}
export interface TaskEvent {
  provider_selection?: TaskProviderSelection
  failure_reason?: string
  attempt?: number
  next_attempt?: number
  retry_task_id?: number
  sequence: number
  type: string
  created_at: string
}
export interface TaskProviderSelection {
  tier: string
  tier_checked_at?: string
  has_trusted: boolean
  requested_count: number
  eligible_count: number
  rejected_total: number
  rejected_omitted: number
  rejections: {
    provider_id: string
    provider_identity?: ProviderIdentity
    reason: string
    observation_checked_at?: string
  }[]
}
export interface TaskEvents {
  events: TaskEvent[]
  next_cursor?: number
}

export interface TaskSubjectProvider {
  id: string
  name?: string
  service_url?: string
}

export interface TaskSubjectInfo {
  subject_type:
    | 'storage_content'
    | 'storage_copy'
    | 'storage_data_set'
    | 'bucket'
    | 'provider'
    | 'storage_replacement'
    | 'wallet_operation'
    | 'storage_commit_request'
  subject_key: string
  bucket?: string
  file?: { key: string; source: 'current' | 'historical' | 'deleted'; other_versions: number }
  size?: number
  copy_index?: number
  local_data_set_id?: number
  data_set_id?: string
  provider?: TaskSubjectProvider
  source_provider?: TaskSubjectProvider
  target_provider?: TaskSubjectProvider
  wallet?: { operation: 'fund' | 'withdraw' | 'approve'; amount?: string }
  content_count?: number
}

/** The storage registration a Confirm storage task holds while it is flagged for attention. */
export interface TaskStorageConfirmation {
  request_id: string
  reason_code: string
  provider_id: string
  provider_identity?: ProviderIdentity
  data_set_id?: string
  piece_count: number
  piece_cids: string[]
  tx_hash: string | null
  confirmed_tx_hash: string | null
  submit_error?: string
  submitted_at: string
  attention_at: string
}

export interface TaskListResponse {
  tasks: TaskItem[]
  next_cursor?: number
}

export interface TaskStatusCount {
  type: string
  status: string
  count: number
}

export interface PaymentAccountData {
  funds: string | null
  available_funds: string | null
  withdrawable_funds: string | null
  lockup_current: string | null
  lockup_rate: string | null
  lockup_last_settled_at: string | null
  funded_until_epoch: string | null
  funded_until_time?: string
  runway_seconds?: number
  lockup_rate_per_day: string | null
  lockup_rate_per_month: string | null
  no_active_spend: boolean
}

export interface WalletData {
  configured: boolean
  identity?: {
    address: string
    nonce: number | null
  }
  chain?: {
    network: string
    chain_id: number
    current_epoch: string | null
    epoch_duration_seconds: number
  }
  wallet_balances?: {
    fil_gas: string | null
    usdfc: string | null
  }
  payment_account?: PaymentAccountData | null
  contracts?: {
    payments_address: string
    usdfc_address: string
    usdfc_decimals: number
  }
  partial_errors?: Record<string, string>
}

export type FilecoinReadinessStatus = 'ready' | 'warning' | 'blocked' | 'unknown'

export interface FilecoinReadinessCheck {
  id: string
  status: FilecoinReadinessStatus
  message: string
  action?: string
  required_usdfc?: string
}

export interface FilecoinReadinessData {
  status: FilecoinReadinessStatus
  mode: 'runtime' | 'draft'
  checked_at: string
  checks: FilecoinReadinessCheck[]
  partial_errors?: Record<string, string>
}

export type WalletOperationType = 'fund' | 'withdraw' | 'approve'
export type WalletOperationStatus = 'pending' | 'running' | 'submitted' | 'confirmed' | 'failed' | 'unknown'

export interface WalletOperation {
  id: number
  type: WalletOperationType
  client_request_id: string
  amount: string
  status: WalletOperationStatus
  tx_hash?: string
  last_error?: string
  started_at?: string
  submitted_at?: string
  completed_at?: string
  created_at: string
  updated_at: string
}

export interface WalletOperationResponse {
  operation: WalletOperation
}

export interface WalletOperationsResponse {
  operations: WalletOperation[]
}

export interface SettingsFieldError {
  field: string
  message: string
}

export interface SettingsData {
  mode: 'ready' | 'setup'
  config_path: string
  writable: boolean
  runtime_available?: boolean
  runtime_filecoin_default_copies?: number
  runtime_encrypt_new_buckets?: boolean
  restart_required: boolean
  s3_users: SettingsS3UsersStatus
  config: SettingsEditableConfig
  manual: SettingsManualConfig
  secrets: SettingsSecretStatus
  metadata: Record<string, SettingsFieldMetadata>
  defaults: SettingsDefaults
  env_managed: Record<string, string>
  validation_errors?: SettingsFieldError[]
}

export interface SettingsValidationData {
  validation_errors: SettingsFieldError[]
}

export interface SettingsFieldMetadata {
  label: string
  description: string
  env?: string
  editable: boolean
  secret: boolean
}

export interface SettingsDefaults {
  filecoin_rpc_urls: Record<string, string>
}

export interface SettingsS3UsersStatus {
  available: boolean
  reason?: string
}

export interface SettingsEditableConfig {
  server: SettingsServerConfig
  s3: SettingsS3Config
  filecoin: SettingsFilecoinConfig
  cache: SettingsCacheConfig
  worker: SettingsWorkerConfig
  logging: SettingsLoggingConfig
}

export interface SettingsServerConfig {
  port: string
  tls: SettingsTLSConfig
  max_connections: number
  max_requests: number
  read_stall_timeout: string
  write_stall_timeout: string
}

export interface SettingsTLSConfig {
  enabled: boolean
  cert_file: string
  key_file: string
}

export interface SettingsS3Config {
  region: string
  max_buckets_per_user: number
  encrypt_new_buckets: boolean
}

export interface SettingsFilecoinConfig {
  network: string
  rpc_url: string
  with_cdn: boolean
  allow_private_networks: boolean
  default_copies: number
  anchor_provider_tier: AnchorProviderTier
  upload_speed_test: SettingsUploadSpeedTestConfig
  observability: SettingsObservabilityConfig
}

export type UploadSpeedAutoScope = 'trusted' | 'all'

export interface SettingsUploadSpeedTestConfig {
  auto_scope: UploadSpeedAutoScope
  retest_interval: string
}

export interface SettingsObservabilityConfig {
  interval: string
  timeout: string
  concurrency: number
}

export interface SettingsCacheConfig {
  dir: string
  max_size_gb: number
  eviction_policy: string
  lru_high_watermark_percent: number
  lru_low_watermark_percent: number
}

export interface SettingsWorkerConfig {
  tasks: SettingsTaskWorkerConfig
}

export interface SettingsTaskWorkerConfig {
  concurrency: number
  poll_interval: string
  lease_duration: string
  upload_concurrency: number
  commit_max_pieces: number
  commit_max_wait: string
  removal_max_pieces: number
  removal_max_wait: string
  commit_max_backlog: number
  commit_seal_on_cache_pressure: boolean
}

export interface SettingsLoggingConfig {
  level: string
  format: string
  s3_access: SettingsS3AccessLoggingConfig
}

export interface SettingsS3AccessLoggingConfig {
  enabled: boolean
  level: string
}

export interface SettingsManualField {
  configured: boolean
  field: string
  env?: string
}

export interface SettingsManualConfig {
  database: {
    driver: string
    dsn: string
    dsn_configured: boolean
    max_open_conns: number
    max_idle_conns: number
  }
  admin: { addr_configured: boolean }
  filecoin_private_key: SettingsManualField
  config_doc: string
}

export interface SettingsSecretStatus {
  filecoin_private_key_configured: boolean
}

export interface SettingsS3Credentials {
  access_key: string
  secret_key: string
  role?: S3UserRole
}

export type S3UserRole = 'user' | 'userplus' | 'admin'

export interface S3User {
  access_key: string
  name: string
  role: S3UserRole
  bucket_count: number
}

export interface S3UserCredentials extends SettingsS3Credentials {
  name: string
  role: S3UserRole
}

export type SettingsUpdatePayload = Partial<{
  server: Partial<{
    port: string
    tls: Partial<SettingsTLSConfig>
    max_connections: number
    max_requests: number
    read_stall_timeout: string
    write_stall_timeout: string
  }>
  s3: Partial<SettingsS3Config>
  filecoin: Partial<Omit<SettingsFilecoinConfig, 'observability' | 'upload_speed_test'>> & {
    observability?: Partial<SettingsObservabilityConfig>
    upload_speed_test?: Partial<SettingsUploadSpeedTestConfig>
  }
  cache: Partial<SettingsCacheConfig>
  worker: Partial<{
    tasks: Partial<SettingsTaskWorkerConfig>
  }>
  logging: Partial<Pick<SettingsLoggingConfig, 'level' | 'format'>> & {
    s3_access?: Partial<SettingsS3AccessLoggingConfig>
  }
}>

export interface FilecoinReadinessPreflightPayload {
  filecoin: Partial<Omit<SettingsFilecoinConfig, 'observability' | 'upload_speed_test'>> & {
    observability?: Partial<SettingsObservabilityConfig>
  }
}

export const api = {
  getAuthSession: (options?: APIRequestOptions) => {
    const epoch = adminAuthEpoch
    return fetchJSON<AuthSession>('/auth/session', options).then((session) =>
      storeAuthSession(session, epoch, options?.signal)
    )
  },
  login: (payload: { username: string; password: string; remember?: boolean }) => {
    const epoch = ++adminAuthEpoch
    return fetchJSON<AuthSession>('/auth/login', {
      method: 'POST',
      body: JSON.stringify(payload),
    }).then((session) => storeAuthSession(session, epoch))
  },
  refreshAuthSession: (options?: APIRequestOptions) => {
    const epoch = adminAuthEpoch
    return fetchJSON<AuthSession>('/auth/refresh', { method: 'POST', ...options }).then((session) =>
      storeAuthSession(session, epoch, options?.signal)
    )
  },
  logout: () => {
    const epoch = ++adminAuthEpoch
    return fetchJSON<void>(
      '/auth/logout',
      { method: 'POST' },
      { expectedStatus: 204, invalidateOnUnauthorized: false }
    ).then(() => {
      checkAuthEpoch(epoch)
      setAdminCSRFToken('')
    })
  },
  getOverview: () => fetchJSON<OverviewData>('/overview'),
  getMonitoring: (signal?: AbortSignal) => fetchJSON<MonitoringData>('/monitoring', { signal }),
  getBuckets: () => fetchJSON<BucketItem[]>('/buckets'),
  getBucket: (name: string) => fetchJSON<BucketDetail>(`/buckets/${encodeURIComponent(name)}`),
  createBucket: (payload: {
    name: string
    owner_access_key: string
    default_copies?: number | null
    minimum_durable_copies?: number | null
    provider_selection_strategy?: ProviderSelectionStrategy
    encrypted?: boolean
  }) =>
    fetchJSON<BucketMutationResponse>('/buckets', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  updateBucketOwner: (name: string, ownerAccessKey: string) =>
    fetchJSON<BucketMutationResponse>(`/buckets/${encodeURIComponent(name)}/owner`, {
      method: 'PUT',
      body: JSON.stringify({ owner_access_key: ownerAccessKey }),
    }),
  updateBucketCopyPolicy: (
    name: string,
    policy: { default_copies?: number | null; minimum_durable_copies?: number | null }
  ) =>
    fetchJSON<BucketMutationResponse>(`/buckets/${encodeURIComponent(name)}/copy-policy`, {
      method: 'PUT',
      body: JSON.stringify(policy),
    }),
  startProviderReplacement: (
    name: string,
    dataSetID: number,
    request: {
      mode: 'automatic' | 'manual'
      provider_id?: string
      client_request_id: string
      price_list_fingerprint: string
    }
  ) =>
    fetchJSON<ProviderReplacement>(`/buckets/${encodeURIComponent(name)}/data-sets/${dataSetID}/replacement`, {
      method: 'POST',
      body: JSON.stringify(request),
    }),
  getReplacementProviders: (name: string, dataSetID: number) =>
    fetchJSON<{ providers: ReplacementProviderCandidate[] }>(
      `/buckets/${encodeURIComponent(name)}/data-sets/${dataSetID}/replacement/providers`
    ),
  getWarmStoragePriceList: () => fetchJSON<WarmStoragePriceList>('/filecoin/warm-storage/price-list'),
  refreshProviderTiers: () =>
    fetchJSON<ProviderTierRefreshResult>('/observability/provider-tiers/refresh', { method: 'POST' }),
  refreshProvider: (providerID: string) =>
    fetchJSON<{
      provider_id: string
      profile_result: { success: boolean; attempted_at: string; collected_at?: string; error?: string }
      health_result: { success: boolean; attempted_at: string; observed_at?: string; error?: string }
    }>(`/observability/providers/${encodeURIComponent(providerID)}/refresh`, {
      method: 'POST',
    }),
  getBucketObjects: (name: string, params: { prefix?: string; delimiter?: string; after?: string; limit?: number }) => {
    const sp = new URLSearchParams()
    if (params.prefix) sp.set('prefix', params.prefix)
    if (params.delimiter) sp.set('delimiter', params.delimiter)
    if (params.after) sp.set('after', params.after)
    if (params.limit) sp.set('limit', params.limit.toString())
    const qs = sp.toString()
    return fetchJSON<ObjectListResponse>(`/buckets/${encodeURIComponent(name)}/objects${qs ? `?${qs}` : ''}`)
  },
  deleteBucketObject: (name: string, key: string) => {
    const sp = new URLSearchParams()
    sp.set('key', key)
    return fetchJSON<ObjectDeleteMarkerResponse>(`/buckets/${encodeURIComponent(name)}/objects?${sp.toString()}`, {
      method: 'DELETE',
    })
  },
  uploadBucketObject: (
    name: string,
    params: {
      key: string
      file: File
      maxObjectSize?: number
      onProgress?: (progress: ObjectUploadClientProgress) => void
    }
  ) =>
    new Promise<ObjectUploadResponse>((resolve, reject) => {
      const sizeError = validateFOCUploadSize(params.file.size, params.maxObjectSize)
      if (sizeError) {
        reject(new Error(sizeError))
        return
      }
      const epoch = adminAuthEpoch
      const xhr = new XMLHttpRequest()
      xhr.open(
        'POST',
        `${BASE}/buckets/${encodeURIComponent(name)}/objects/upload?key=${encodeURIComponent(params.key)}`
      )
      xhr.withCredentials = true
      if (adminCSRFToken) xhr.setRequestHeader(csrfHeader, adminCSRFToken)
      xhr.setRequestHeader('Content-Type', params.file.type || 'application/octet-stream')
      xhr.timeout = 60 * 60 * 1000
      xhr.upload.onprogress = (event) => {
        if (!event.lengthComputable || event.total <= 0) return
        params.onProgress?.({
          loaded: event.loaded,
          total: event.total,
          percent: Math.round((event.loaded / event.total) * 100),
        })
      }
      xhr.onload = () => {
        try {
          checkAuthEpoch(epoch)
        } catch (error) {
          reject(error)
          return
        }
        if (xhr.status === 401) {
          setAdminCSRFToken('')
          notifyAuthInvalidated()
        }
        let body: unknown
        try {
          body = xhr.responseText ? JSON.parse(xhr.responseText) : undefined
        } catch {
          if (xhr.status !== 413) {
            reject(new Error(`API error: ${xhr.status}`))
            return
          }
        }
        if (xhr.status >= 200 && xhr.status < 300) {
          resolve(body as ObjectUploadResponse)
          return
        }
        const errorBody = body as { error?: string } | undefined
        if (xhr.status === 413) {
          const bucketLimit = typeof errorBody?.error === 'string' && errorBody.error.startsWith('EntityTooLarge:')
          reject(new APIError(uploadSizeError(bucketLimit ? params.maxObjectSize : undefined), xhr.status))
          return
        }
        reject(new Error(errorBody?.error || `API error: ${xhr.status}`))
      }
      xhr.onerror = () => reject(new Error('Network error'))
      xhr.ontimeout = () => reject(new Error('Upload timed out'))
      xhr.send(params.file)
    }),
  getBucketDeletedObjects: (name: string, params: { prefix?: string; after?: string; limit?: number }) => {
    const sp = new URLSearchParams()
    if (params.prefix) sp.set('prefix', params.prefix)
    if (params.after) sp.set('after', params.after)
    if (params.limit) sp.set('limit', params.limit.toString())
    const qs = sp.toString()
    return fetchJSON<DeletedObjectListResponse>(
      `/buckets/${encodeURIComponent(name)}/objects/deleted${qs ? `?${qs}` : ''}`
    )
  },
  restoreBucketObject: (name: string, payload: { key: string; delete_marker_version_id: string }) =>
    fetchJSON<RestoreObjectResponse>(`/buckets/${encodeURIComponent(name)}/objects/restore`, {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  permanentlyDeleteBucketObjectVersion: (name: string, payload: { key: string; version_id: string }) =>
    fetchJSON<PermanentDeleteObjectResponse>(`/buckets/${encodeURIComponent(name)}/objects/permanent-delete`, {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  permanentlyDeleteDeletedBucketObject: (name: string, payload: { key: string; delete_marker_version_id: string }) =>
    fetchJSON<PermanentDeleteDeletedObjectResponse>(
      `/buckets/${encodeURIComponent(name)}/objects/deleted/permanent-delete`,
      {
        method: 'POST',
        body: JSON.stringify(payload),
      }
    ),
  getBucketObjectVersions: (name: string, params: { key: string; limit?: number; version_marker?: string }) => {
    const sp = new URLSearchParams()
    sp.set('key', params.key)
    if (params.limit) sp.set('limit', params.limit.toString())
    if (params.version_marker) sp.set('version_marker', params.version_marker)
    return fetchJSON<ObjectVersionListResponse>(
      `/buckets/${encodeURIComponent(name)}/objects/versions?${sp.toString()}`
    )
  },
  restoreBucketObjectVersion: (
    name: string,
    payload: { key: string; version_id: string; expected_current_version_id: string }
  ) =>
    fetchJSON<RestoreObjectVersionResponse>(`/buckets/${encodeURIComponent(name)}/objects/versions/restore`, {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  getBucketStorageRiskVersions: (
    name: string,
    params: {
      prefix?: string
      key?: string
      local_data_set_id?: number
      key_marker?: string
      version_marker?: string
      created_at_marker?: string
      stale_before?: string
      limit?: number
    }
  ) => {
    const sp = new URLSearchParams()
    if (params.prefix) sp.set('prefix', params.prefix)
    if (params.key) sp.set('key', params.key)
    if (params.local_data_set_id) sp.set('local_data_set_id', params.local_data_set_id.toString())
    if (params.key_marker) sp.set('key_marker', params.key_marker)
    if (params.version_marker) sp.set('version_marker', params.version_marker)
    if (params.created_at_marker) sp.set('created_at_marker', params.created_at_marker)
    if (params.stale_before) sp.set('stale_before', params.stale_before)
    if (params.limit) sp.set('limit', params.limit.toString())
    const qs = sp.toString()
    return fetchJSON<BucketStorageRiskVersionsResponse>(
      `/buckets/${encodeURIComponent(name)}/storage-health/affected-versions${qs ? `?${qs}` : ''}`
    )
  },
  getObjectStatusDetail: (name: string, versionId: string) =>
    fetchJSON<ObjectStatusDetail>(
      `/buckets/${encodeURIComponent(name)}/objects/status-detail?version_id=${encodeURIComponent(versionId)}`
    ),
  getObjectProvenance: (name: string, versionId: string) =>
    fetchJSON<ObjectProvenance>(
      `/buckets/${encodeURIComponent(name)}/objects/provenance?version_id=${encodeURIComponent(versionId)}`
    ),
  getObjectDownloadUrl: (name: string, key: string, versionId?: string) => {
    const params = [`key=${encodeURIComponent(key)}`]
    if (versionId) params.push(`version_id=${encodeURIComponent(versionId)}`)
    return `${BASE}/buckets/${encodeURIComponent(name)}/objects/download?${params.join('&')}`
  },
  getCommitBatches: (params: { status?: CommitBatchStatus; limit?: number; cursor?: string }, signal?: AbortSignal) => {
    const sp = new URLSearchParams()
    if (params.status) sp.set('status', params.status)
    if (params.limit) sp.set('limit', params.limit.toString())
    if (params.cursor) sp.set('cursor', params.cursor)
    return fetchJSON<CommitBatchListResponse>(`/commit-batches?${sp.toString()}`, { signal })
  },
  getCommitBatch: (id: string, signal?: AbortSignal) =>
    fetchJSON<CommitBatchDetails>(`/commit-batches/${encodeURIComponent(id)}`, { signal }),
  sealCommitBatch: (id: string) =>
    fetchJSON<CommitBatch>(`/commit-batches/${encodeURIComponent(id)}/seal`, { method: 'POST' }),
  getTasks: (params: { scope?: TaskScope; type?: string; status?: string; limit?: number; cursor?: number }) => {
    const sp = new URLSearchParams({ scope: params.scope ?? 'work' })
    if (params.type) sp.set('type', params.type)
    if (params.status) sp.set('status', params.status)
    if (params.limit) sp.set('limit', params.limit.toString())
    if (params.cursor) sp.set('cursor', params.cursor.toString())
    const qs = sp.toString()
    return fetchJSON<TaskListResponse>(`/tasks${qs ? `?${qs}` : ''}`)
  },
  getTask: (id: number) => fetchJSON<TaskDetail>(`/tasks/${id}`),
  getTaskHistory: (id: number, cursor?: number) =>
    fetchJSON<TaskListResponse>(`/tasks/${id}/history?limit=20${cursor ? `&cursor=${cursor}` : ''}`),
  getTaskEvents: (id: number, cursor?: number) =>
    fetchJSON<TaskEvents>(`/tasks/${id}/events?limit=20${cursor ? `&cursor=${cursor}` : ''}`),
  getTaskStats: (scope: TaskScope = 'work') => fetchJSON<TaskStatusCount[]>(`/tasks/stats?scope=${scope}`),
  getTaskSubject: (type: TaskSubjectInfo['subject_type'], key: string, signal?: AbortSignal) =>
    fetchJSON<TaskSubjectInfo>(`/task-subjects/${encodeURIComponent(type)}/${encodeURIComponent(key)}`, { signal }),
  retryTask: (id: number) => fetchJSON<{ task_id: number }>(`/tasks/${id}/retry`, { method: 'POST' }),
  acknowledgeTask: (id: number) => fetchJSON(`/tasks/${id}/acknowledge`, { method: 'POST' }),
  previewAcknowledgeTasks: (payload: { type?: string }) => {
    const qs = payload.type ? `?${new URLSearchParams({ type: payload.type }).toString()}` : ''
    return fetchJSON<{ count: number; as_of: string }>(`/tasks/acknowledge/preview${qs}`)
  },
  acknowledgeTasks: (payload: { type?: string; failed_before: string }) =>
    fetchJSON<{ acknowledged: number }>('/tasks/acknowledge', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  getSystemInfo: () => fetchJSON<OverviewData['system']>('/system/info'),
  getWorkers: () => fetchJSON<{ workers: Record<string, boolean> }>('/workers'),
  getCacheStats: () => fetchJSON<{ used_bytes: number; max_bytes: number }>('/cache/stats'),
  getWallet: () => fetchJSON<WalletData>('/wallet'),
  getFilecoinReadiness: () => fetchJSON<FilecoinReadinessData>('/filecoin/readiness'),
  getUploadSpeedSummary: () => fetchJSON<UploadSpeedSummary>('/observability/providers/upload-speed-summary'),
  startAllUploadSpeedTests: () =>
    fetchJSON<{ queued: number }>('/observability/providers/upload-speed-tests', { method: 'POST' }),
  getObservabilityProviders: (
    params: Pick<ObservabilityListParams, 'status' | 'provider_id' | 'limit' | 'offset'> = {}
  ) =>
    fetchJSON<ObservabilityListResponse<ObservabilityProviderObservation>>(
      `/observability/providers${observabilityListQuery(params)}`
    ),
  testProviderUploadSpeed: (providerID: string) =>
    fetchJSON<{ task_id: number; state: 'testing' }>(
      `/observability/providers/${encodeURIComponent(providerID)}/upload-speed-test`,
      { method: 'POST' }
    ),
  getObservabilityDataSets: (params: ObservabilityListParams = {}) =>
    fetchJSON<ObservabilityDataSetListResponse>(`/observability/data-sets${observabilityListQuery(params)}`),
  refreshDataSetStorageHealth: (params: { bucket?: string; bucket_id?: number } = {}) => {
    const sp = new URLSearchParams()
    if (params.bucket) sp.set('bucket', params.bucket)
    if (params.bucket_id !== undefined) sp.set('bucket_id', params.bucket_id.toString())
    const qs = sp.toString()
    return fetchJSON<ObservabilityListResponse<unknown>>(`/observability/data-sets/refresh${qs ? `?${qs}` : ''}`, {
      method: 'POST',
    })
  },
  preflightFilecoin: (payload: FilecoinReadinessPreflightPayload) =>
    fetchJSON<FilecoinReadinessData>('/filecoin/readiness/preflight', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  getWalletOperations: (limit = 20) => fetchJSON<WalletOperationsResponse>(`/wallet/operations?limit=${limit}`),
  fundWallet: (payload: { client_request_id: string; amount: string }) =>
    fetchJSON<WalletOperationResponse>('/wallet/fund', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  withdrawWallet: (payload: { client_request_id: string; amount: string }) =>
    fetchJSON<WalletOperationResponse>('/wallet/withdraw', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  approveWallet: (payload: { client_request_id: string }) =>
    fetchJSON<WalletOperationResponse>('/wallet/approve', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  getSettings: () => fetchJSON<SettingsData>('/settings'),
  updateSettings: (payload: SettingsUpdatePayload) =>
    fetchJSON<SettingsData>('/settings', {
      method: 'PUT',
      body: JSON.stringify(payload),
    }),
  validateSettings: (payload: SettingsUpdatePayload) =>
    fetchJSON<SettingsValidationData>('/settings/validate', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  getS3Users: () => fetchJSON<S3User[]>('/s3-users'),
  createS3User: (payload: { name?: string; role?: S3UserRole } = {}) =>
    fetchJSON<S3UserCredentials>('/s3-users', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  updateS3User: (accessKey: string, payload: { name?: string; role?: S3UserRole }) =>
    fetchJSON<S3User>(`/s3-users/${encodeURIComponent(accessKey)}`, {
      method: 'PUT',
      body: JSON.stringify(payload),
    }),
  rotateS3UserSecret: (accessKey: string) =>
    fetchJSON<S3UserCredentials>(`/s3-users/${encodeURIComponent(accessKey)}/secret`, {
      method: 'POST',
      body: JSON.stringify({}),
    }),
  deleteS3User: (accessKey: string) =>
    fetchJSON<void>(`/s3-users/${encodeURIComponent(accessKey)}`, {
      method: 'DELETE',
    }),
}

function observabilityListQuery(params: ObservabilityListParams) {
  const sp = new URLSearchParams()
  if (params.status) sp.set('status', params.status)
  if (params.provider_id) sp.set('provider_id', params.provider_id)
  if (params.bucket) sp.set('bucket', params.bucket)
  if (params.bucket_id !== undefined) sp.set('bucket_id', params.bucket_id.toString())
  if (params.limit !== undefined) sp.set('limit', params.limit.toString())
  if (params.offset !== undefined) sp.set('offset', params.offset.toString())
  const qs = sp.toString()
  return qs ? `?${qs}` : ''
}
