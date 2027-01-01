import axios, { type AxiosResponse } from 'axios'
import { APIError, RequestError, responseError, uploadSizeError } from './errors'
import type {
  AuthSession,
  BucketDetail,
  BucketItem,
  BucketMutationResponse,
  BucketStorageRiskVersionsResponse,
  CommitBatch,
  CommitBatchDetails,
  CommitBatchListResponse,
  CommitBatchStatus,
  DeletedObjectListResponse,
  FilecoinReadinessData,
  FilecoinReadinessPreflightPayload,
  MonitoringData,
  ObjectDeleteMarkerResponse,
  ObjectListResponse,
  ObjectProvenance,
  ObjectStatusDetail,
  ObjectUploadClientProgress,
  ObjectUploadResponse,
  ObjectVersionListResponse,
  ObservabilityDataSetListResponse,
  ObservabilityListParams,
  ObservabilityListResponse,
  ObservabilityProviderObservation,
  OverviewData,
  PermanentDeleteDeletedObjectResponse,
  PermanentDeleteObjectResponse,
  ProviderReplacement,
  ProviderSelectionStrategy,
  ProviderTierRefreshResult,
  ReplacementProviderCandidate,
  RestoreObjectResponse,
  RestoreObjectVersionResponse,
  S3User,
  S3UserCredentials,
  S3UserRole,
  SettingsData,
  SettingsUpdatePayload,
  SettingsValidationData,
  TaskDetail,
  TaskEvents,
  TaskListResponse,
  TaskScope,
  TaskStatusCount,
  TaskSubjectInfo,
  UploadSpeedSummary,
  WalletData,
  WalletOperationResponse,
  WalletOperationsResponse,
  WarmStoragePriceList,
} from './types'

export { APIError, objectVersionAlreadyCurrentCode, RequestError } from './errors'
export type * from './types'

const BASE = '/api/v1'
const csrfHeader = 'X-SynapS3-CSRF'

let adminCSRFToken = ''
let adminAuthEpoch = 0
const authInvalidationListeners = new Set<() => void>()

export const internalRootOwnerAccessKey = '__internal_root__'
export const maxFOCUploadSize = 1_065_353_216

export function validateFOCUploadSize(size: number, maxSize: number = maxFOCUploadSize) {
  return size > maxSize ? uploadSizeError(maxSize) : null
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

type APIRequestOptions = Pick<RequestInit, 'signal'>

interface RequestOptions extends APIRequestOptions {
  method?: 'POST' | 'PUT' | 'DELETE'
  data?: unknown
  params?: URLSearchParams
  upload?: {
    file: File
    maxObjectSize?: number
    onProgress?: (progress: ObjectUploadClientProgress) => void
  }
}

function transportError(error: unknown, uploading: boolean) {
  if (axios.isCancel(error)) return new DOMException('Request canceled', 'AbortError')
  if (axios.isAxiosError(error) && (error.code === 'ECONNABORTED' || error.code === 'ETIMEDOUT')) {
    return new RequestError(uploading ? 'Upload timed out. Try again.' : 'Request timed out. Try again.')
  }
  return new RequestError('Could not reach the server. Check your connection and try again.')
}

function queryParams(params: Record<string, string | number | undefined>, { includeZero = false } = {}) {
  const search = new URLSearchParams()
  for (const [key, value] of Object.entries(params)) {
    if (value || (includeZero && value === 0)) search.set(key, String(value))
  }
  return search
}

async function request<T>(url: string, options: RequestOptions = {}): Promise<T> {
  const epoch = adminAuthEpoch
  const { method = 'GET', data, params, upload, signal } = options
  const headers: Record<string, string> = {}
  if (method !== 'GET' && adminCSRFToken) headers[csrfHeader] = adminCSRFToken
  if (upload) headers['Content-Type'] = upload.file.type || 'application/octet-stream'

  let response: AxiosResponse<T>
  try {
    response = await axios.request<T>({
      baseURL: BASE,
      url,
      method,
      headers,
      params,
      data: upload?.file ?? data,
      signal: signal ?? undefined,
      validateStatus: () => true,
      timeout: upload ? 60 * 60 * 1000 : 0,
      onUploadProgress:
        upload?.onProgress &&
        (({ loaded, total }) => {
          if (!total || epoch !== adminAuthEpoch || signal?.aborted) return
          upload.onProgress?.({ loaded, total, percent: Math.round((loaded / total) * 100) })
        }),
    })
  } catch (error) {
    checkAuthEpoch(epoch, signal)
    throw transportError(error, Boolean(upload))
  }

  checkAuthEpoch(epoch, signal)
  const { status } = response
  const loggingOut = url === '/auth/logout'
  if (status === 401 && !loggingOut) {
    setAdminCSRFToken('')
    notifyAuthInvalidated()
  }
  if (status < 200 || status >= 300 || (loggingOut && status !== 204)) {
    throw responseError(status, response.data, upload)
  }
  if (status === 204) return undefined as T
  if (response.data == null || typeof response.data !== 'object') {
    throw new APIError('Could not read the server response. Try again.', status)
  }
  return response.data
}

export const api = {
  getAuthSession: async (options?: APIRequestOptions) => {
    const epoch = adminAuthEpoch
    const session = await request<AuthSession>('/auth/session', options)
    checkAuthEpoch(epoch, options?.signal)
    if (adminCSRFToken !== session.csrf_token) setAdminCSRFToken(session.csrf_token)
    return session
  },
  login: (payload: { username: string; password: string; remember?: boolean }) => {
    const epoch = ++adminAuthEpoch
    return request<AuthSession>('/auth/login', {
      method: 'POST',
      data: payload,
    }).then((session) => storeAuthSession(session, epoch))
  },
  refreshAuthSession: (options?: APIRequestOptions) => {
    const epoch = adminAuthEpoch
    return request<AuthSession>('/auth/refresh', { method: 'POST', ...options }).then((session) =>
      storeAuthSession(session, epoch, options?.signal)
    )
  },
  logout: async () => {
    const epoch = adminAuthEpoch
    await request<void>('/auth/logout', { method: 'POST' })
    checkAuthEpoch(epoch)
    setAdminCSRFToken('')
  },
  getOverview: (signal?: AbortSignal) => request<OverviewData>('/overview', { signal }),
  getMonitoring: (signal?: AbortSignal) => request<MonitoringData>('/monitoring', { signal }),
  getBuckets: (signal?: AbortSignal) => request<BucketItem[]>('/buckets', { signal }),
  getBucket: (name: string, signal?: AbortSignal) =>
    request<BucketDetail>(`/buckets/${encodeURIComponent(name)}`, { signal }),
  createBucket: (payload: {
    name: string
    owner_access_key: string
    default_copies?: number | null
    minimum_durable_copies?: number | null
    provider_selection_strategy?: ProviderSelectionStrategy
    encrypted?: boolean
  }) =>
    request<BucketMutationResponse>('/buckets', {
      method: 'POST',
      data: payload,
    }),
  updateBucketOwner: (name: string, ownerAccessKey: string) =>
    request<BucketMutationResponse>(`/buckets/${encodeURIComponent(name)}/owner`, {
      method: 'PUT',
      data: { owner_access_key: ownerAccessKey },
    }),
  updateBucketCopyPolicy: (
    name: string,
    policy: { default_copies?: number | null; minimum_durable_copies?: number | null }
  ) =>
    request<BucketMutationResponse>(`/buckets/${encodeURIComponent(name)}/copy-policy`, {
      method: 'PUT',
      data: policy,
    }),
  startProviderReplacement: (
    name: string,
    dataSetID: number,
    payload: {
      mode: 'automatic' | 'manual'
      provider_id?: string
      client_request_id: string
      price_list_fingerprint: string
    }
  ) =>
    request<ProviderReplacement>(`/buckets/${encodeURIComponent(name)}/data-sets/${dataSetID}/replacement`, {
      method: 'POST',
      data: payload,
    }),
  getReplacementProviders: (name: string, dataSetID: number, signal?: AbortSignal) =>
    request<{ providers: ReplacementProviderCandidate[] }>(
      `/buckets/${encodeURIComponent(name)}/data-sets/${dataSetID}/replacement/providers`,
      { signal }
    ),
  getWarmStoragePriceList: (signal?: AbortSignal) =>
    request<WarmStoragePriceList>('/filecoin/warm-storage/price-list', { signal }),
  refreshProviderTiers: () =>
    request<ProviderTierRefreshResult>('/observability/provider-tiers/refresh', { method: 'POST' }),
  refreshProvider: (providerID: string) =>
    request<{
      provider_id: string
      profile_result: { success: boolean; attempted_at: string; collected_at?: string; error?: string }
      health_result: { success: boolean; attempted_at: string; observed_at?: string; error?: string }
    }>(`/observability/providers/${encodeURIComponent(providerID)}/refresh`, {
      method: 'POST',
    }),
  getBucketObjects: (
    name: string,
    params: { prefix?: string; delimiter?: string; after?: string; limit?: number },
    signal?: AbortSignal
  ) =>
    request<ObjectListResponse>(`/buckets/${encodeURIComponent(name)}/objects`, {
      params: queryParams(params),
      signal,
    }),
  deleteBucketObject: (name: string, key: string) =>
    request<ObjectDeleteMarkerResponse>(`/buckets/${encodeURIComponent(name)}/objects`, {
      method: 'DELETE',
      params: new URLSearchParams({ key }),
    }),
  uploadBucketObject: async (
    name: string,
    params: {
      key: string
      file: File
      maxObjectSize?: number
      onProgress?: (progress: ObjectUploadClientProgress) => void
      signal?: AbortSignal
    }
  ) => {
    const sizeError = validateFOCUploadSize(params.file.size, params.maxObjectSize)
    if (sizeError) throw new RequestError(sizeError)
    return request<ObjectUploadResponse>(
      `/buckets/${encodeURIComponent(name)}/objects/upload?key=${encodeURIComponent(params.key)}`,
      { method: 'POST', upload: params, signal: params.signal }
    )
  },
  getBucketDeletedObjects: (
    name: string,
    params: { prefix?: string; after?: string; limit?: number },
    signal?: AbortSignal
  ) =>
    request<DeletedObjectListResponse>(`/buckets/${encodeURIComponent(name)}/objects/deleted`, {
      params: queryParams(params),
      signal,
    }),
  restoreBucketObject: (name: string, payload: { key: string; delete_marker_version_id: string }) =>
    request<RestoreObjectResponse>(`/buckets/${encodeURIComponent(name)}/objects/restore`, {
      method: 'POST',
      data: payload,
    }),
  permanentlyDeleteBucketObjectVersion: (name: string, payload: { key: string; version_id: string }) =>
    request<PermanentDeleteObjectResponse>(`/buckets/${encodeURIComponent(name)}/objects/permanent-delete`, {
      method: 'POST',
      data: payload,
    }),
  permanentlyDeleteDeletedBucketObject: (name: string, payload: { key: string; delete_marker_version_id: string }) =>
    request<PermanentDeleteDeletedObjectResponse>(
      `/buckets/${encodeURIComponent(name)}/objects/deleted/permanent-delete`,
      {
        method: 'POST',
        data: payload,
      }
    ),
  getBucketObjectVersions: (
    name: string,
    params: { key: string; limit?: number; version_marker?: string },
    signal?: AbortSignal
  ) =>
    request<ObjectVersionListResponse>(`/buckets/${encodeURIComponent(name)}/objects/versions`, {
      params: queryParams(params),
      signal,
    }),
  restoreBucketObjectVersion: (
    name: string,
    payload: { key: string; version_id: string; expected_current_version_id: string }
  ) =>
    request<RestoreObjectVersionResponse>(`/buckets/${encodeURIComponent(name)}/objects/versions/restore`, {
      method: 'POST',
      data: payload,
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
    },
    signal?: AbortSignal
  ) =>
    request<BucketStorageRiskVersionsResponse>(
      `/buckets/${encodeURIComponent(name)}/storage-health/affected-versions`,
      { params: queryParams(params), signal }
    ),
  getObjectStatusDetail: (name: string, versionId: string, signal?: AbortSignal) =>
    request<ObjectStatusDetail>(
      `/buckets/${encodeURIComponent(name)}/objects/status-detail?version_id=${encodeURIComponent(versionId)}`,
      { signal }
    ),
  getObjectProvenance: (name: string, versionId: string, signal?: AbortSignal) =>
    request<ObjectProvenance>(
      `/buckets/${encodeURIComponent(name)}/objects/provenance?version_id=${encodeURIComponent(versionId)}`,
      { signal }
    ),
  getObjectDownloadUrl: (name: string, key: string, versionId?: string) => {
    const params = [`key=${encodeURIComponent(key)}`]
    if (versionId) params.push(`version_id=${encodeURIComponent(versionId)}`)
    return `${BASE}/buckets/${encodeURIComponent(name)}/objects/download?${params.join('&')}`
  },
  getCommitBatches: (params: { status?: CommitBatchStatus; limit?: number; cursor?: string }, signal?: AbortSignal) =>
    request<CommitBatchListResponse>('/commit-batches', { params: queryParams(params), signal }),
  getCommitBatch: (id: string, signal?: AbortSignal) =>
    request<CommitBatchDetails>(`/commit-batches/${encodeURIComponent(id)}`, { signal }),
  sealCommitBatch: (id: string) =>
    request<CommitBatch>(`/commit-batches/${encodeURIComponent(id)}/seal`, { method: 'POST' }),
  getTasks: (
    params: { scope?: TaskScope; type?: string; status?: string; limit?: number; cursor?: number },
    signal?: AbortSignal
  ) =>
    request<TaskListResponse>('/tasks', {
      params: queryParams({
        scope: params.scope ?? 'work',
        type: params.type,
        status: params.status,
        limit: params.limit,
        cursor: params.cursor,
      }),
      signal,
    }),
  getTask: (id: number, signal?: AbortSignal) => request<TaskDetail>(`/tasks/${id}`, { signal }),
  getTaskHistory: (id: number, cursor?: number, signal?: AbortSignal) =>
    request<TaskListResponse>(`/tasks/${id}/history?limit=20${cursor ? `&cursor=${cursor}` : ''}`, { signal }),
  getTaskEvents: (id: number, cursor?: number, signal?: AbortSignal) =>
    request<TaskEvents>(`/tasks/${id}/events?limit=20${cursor ? `&cursor=${cursor}` : ''}`, { signal }),
  getTaskStats: (scope: TaskScope = 'work', signal?: AbortSignal) =>
    request<TaskStatusCount[]>(`/tasks/stats?scope=${scope}`, { signal }),
  getTaskSubject: (type: TaskSubjectInfo['subject_type'], key: string, signal?: AbortSignal) =>
    request<TaskSubjectInfo>(`/task-subjects/${encodeURIComponent(type)}/${encodeURIComponent(key)}`, { signal }),
  retryTask: (id: number) => request<{ task_id: number }>(`/tasks/${id}/retry`, { method: 'POST' }),
  acknowledgeTask: (id: number) => request(`/tasks/${id}/acknowledge`, { method: 'POST' }),
  previewAcknowledgeTasks: (payload: { type?: string }, signal?: AbortSignal) =>
    request<{ count: number; as_of: string }>('/tasks/acknowledge/preview', { params: queryParams(payload), signal }),
  acknowledgeTasks: (payload: { type?: string; failed_before: string }) =>
    request<{ acknowledged: number }>('/tasks/acknowledge', {
      method: 'POST',
      data: payload,
    }),
  getSystemInfo: (signal?: AbortSignal) => request<OverviewData['system']>('/system/info', { signal }),
  getWorkers: (signal?: AbortSignal) => request<{ workers: Record<string, boolean> }>('/workers', { signal }),
  getCacheStats: (signal?: AbortSignal) =>
    request<{ used_bytes: number; max_bytes: number }>('/cache/stats', { signal }),
  getWallet: (signal?: AbortSignal) => request<WalletData>('/wallet', { signal }),
  getFilecoinReadiness: (signal?: AbortSignal) => request<FilecoinReadinessData>('/filecoin/readiness', { signal }),
  getUploadSpeedSummary: (signal?: AbortSignal) =>
    request<UploadSpeedSummary>('/observability/providers/upload-speed-summary', { signal }),
  startAllUploadSpeedTests: () =>
    request<{ queued: number }>('/observability/providers/upload-speed-tests', { method: 'POST' }),
  getObservabilityProviders: (
    params: Pick<ObservabilityListParams, 'status' | 'provider_id' | 'limit' | 'offset'> = {},
    signal?: AbortSignal
  ) =>
    request<ObservabilityListResponse<ObservabilityProviderObservation>>('/observability/providers', {
      params: queryParams(params, { includeZero: true }),
      signal,
    }),
  testProviderUploadSpeed: (providerID: string) =>
    request<{ task_id: number; state: 'testing' }>(
      `/observability/providers/${encodeURIComponent(providerID)}/upload-speed-test`,
      { method: 'POST' }
    ),
  getObservabilityDataSets: (params: ObservabilityListParams = {}, signal?: AbortSignal) =>
    request<ObservabilityDataSetListResponse>('/observability/data-sets', {
      params: queryParams({ ...params }, { includeZero: true }),
      signal,
    }),
  refreshDataSetStorageHealth: (params: { bucket?: string; bucket_id?: number } = {}) =>
    request<ObservabilityListResponse<unknown>>('/observability/data-sets/refresh', {
      method: 'POST',
      params: queryParams(params, { includeZero: true }),
    }),
  preflightFilecoin: (payload: FilecoinReadinessPreflightPayload, signal?: AbortSignal) =>
    request<FilecoinReadinessData>('/filecoin/readiness/preflight', {
      method: 'POST',
      data: payload,
      signal,
    }),
  getWalletOperations: (limit = 20, signal?: AbortSignal) =>
    request<WalletOperationsResponse>(`/wallet/operations?limit=${limit}`, { signal }),
  fundWallet: (payload: { client_request_id: string; amount: string }) =>
    request<WalletOperationResponse>('/wallet/fund', {
      method: 'POST',
      data: payload,
    }),
  withdrawWallet: (payload: { client_request_id: string; amount: string }) =>
    request<WalletOperationResponse>('/wallet/withdraw', {
      method: 'POST',
      data: payload,
    }),
  approveWallet: (payload: { client_request_id: string }) =>
    request<WalletOperationResponse>('/wallet/approve', {
      method: 'POST',
      data: payload,
    }),
  getSettings: (signal?: AbortSignal) => request<SettingsData>('/settings', { signal }),
  updateSettings: (payload: SettingsUpdatePayload) =>
    request<SettingsData>('/settings', {
      method: 'PUT',
      data: payload,
    }),
  validateSettings: (payload: SettingsUpdatePayload, signal?: AbortSignal) =>
    request<SettingsValidationData>('/settings/validate', {
      method: 'POST',
      data: payload,
      signal,
    }),
  getS3Users: (signal?: AbortSignal) => request<S3User[]>('/s3-users', { signal }),
  createS3User: (payload: { name?: string; role?: S3UserRole } = {}) =>
    request<S3UserCredentials>('/s3-users', {
      method: 'POST',
      data: payload,
    }),
  updateS3User: (accessKey: string, payload: { name?: string; role?: S3UserRole }) =>
    request<S3User>(`/s3-users/${encodeURIComponent(accessKey)}`, {
      method: 'PUT',
      data: payload,
    }),
  rotateS3UserSecret: (accessKey: string) =>
    request<S3UserCredentials>(`/s3-users/${encodeURIComponent(accessKey)}/secret`, {
      method: 'POST',
      data: {},
    }),
  deleteS3User: (accessKey: string) =>
    request<void>(`/s3-users/${encodeURIComponent(accessKey)}`, {
      method: 'DELETE',
    }),
}
