import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import type {
  CommitBatchStatus,
  FilecoinReadinessPreflightPayload,
  ObservabilityListParams,
  ProviderSelectionStrategy,
  S3UserRole,
  TaskScope,
} from '@/api/client'
import { api } from '@/api/client'

export function useOverview() {
  return useQuery({
    queryKey: ['overview'],
    queryFn: api.getOverview,
    refetchInterval: 10_000,
  })
}

export function useMonitoring() {
  return useQuery({
    queryKey: ['monitoring'],
    queryFn: ({ signal }) => api.getMonitoring(signal),
    staleTime: 15_000,
    refetchInterval: 15_000,
    refetchIntervalInBackground: false,
  })
}

export function useCommitBatches(status: CommitBatchStatus | undefined, cursor: string | undefined) {
  return useQuery({
    queryKey: ['commitBatches', status, cursor],
    queryFn: ({ signal }) => api.getCommitBatches({ status, cursor, limit: 20 }, signal),
    refetchInterval: 10_000,
  })
}

export function useCommitBatch(id: string | null) {
  return useQuery({
    queryKey: ['commitBatch', id],
    queryFn: ({ signal }) => api.getCommitBatch(id ?? '', signal),
    enabled: id !== null,
    refetchInterval: 10_000,
  })
}

export function useBuckets() {
  return useQuery({
    queryKey: ['buckets'],
    queryFn: api.getBuckets,
    refetchInterval: 15_000,
  })
}

export function useBucket(name: string) {
  return useQuery({
    queryKey: ['bucket', name],
    queryFn: () => api.getBucket(name),
    enabled: Boolean(name),
    refetchInterval: 15_000,
  })
}

export function useBucketObjects(
  name: string,
  prefix: string,
  after: string,
  limit = 50,
  delimiter = '/',
  enabled = true
) {
  return useQuery({
    queryKey: ['objects', name, prefix, delimiter, after, limit],
    queryFn: () => api.getBucketObjects(name, { prefix, delimiter, after, limit }),
    enabled: Boolean(name && enabled),
    refetchInterval: 15_000,
  })
}

export function useDeletedBucketObjects(name: string, prefix: string, after: string, limit = 50, enabled = true) {
  return useQuery({
    queryKey: ['deletedObjects', name, prefix, after, limit],
    queryFn: () => api.getBucketDeletedObjects(name, { prefix, after, limit }),
    enabled: Boolean(name && enabled),
    refetchInterval: 15_000,
  })
}

export function useBucketObjectVersions(name: string, key: string, versionMarker: string, limit = 50, enabled = true) {
  return useQuery({
    queryKey: ['objectVersions', name, key, versionMarker, limit],
    queryFn: () => api.getBucketObjectVersions(name, { key, version_marker: versionMarker, limit }),
    enabled: Boolean(name && key && enabled),
    refetchInterval: 15_000,
  })
}

export function useBucketStorageRiskVersions(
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
  enabled = true
) {
  return useQuery({
    queryKey: ['bucketStorageRiskVersions', name, params],
    queryFn: () => api.getBucketStorageRiskVersions(name, params),
    enabled: Boolean(name && enabled),
    refetchInterval: 15_000,
  })
}

export function useObjectStatusDetail(name: string, versionId: string, enabled = true) {
  return useQuery({
    queryKey: ['objectStatusDetail', name, versionId],
    queryFn: () => api.getObjectStatusDetail(name, versionId),
    enabled: Boolean(name && versionId && enabled),
    staleTime: Number.POSITIVE_INFINITY,
  })
}

export function useObjectProvenance(name: string, versionId: string, enabled = true) {
  return useQuery({
    queryKey: ['objectProvenance', name, versionId],
    queryFn: () => api.getObjectProvenance(name, versionId),
    enabled: Boolean(name && versionId && enabled),
    staleTime: 0,
    refetchInterval: (query) => {
      const data = query.state.data
      return data && data.success_copies >= data.requested_copies ? false : 1_000
    },
  })
}

export function useRetryTask() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: api.retryTask,
    onSettled: () => {
      for (const key of [
        'tasks',
        'taskStats',
        'objectProvenance',
        'objects',
        'bucket',
        'buckets',
        'observabilityProviders',
        'replacement-providers',
        'uploadSpeedSummary',
        'commitBatch',
        'commitBatches',
        'task',
        'taskHistory',
        'taskEvents',
      ]) {
        qc.invalidateQueries({ queryKey: [key] })
      }
    },
  })
}

export function useCreateBucket() {
  const qc = useQueryClient()

  return useMutation({
    mutationFn: (payload: {
      name: string
      ownerAccessKey: string
      defaultCopies: number | null
      minimumDurableCopies: number | null
      providerSelectionStrategy: ProviderSelectionStrategy
      encrypted: boolean | undefined
    }) =>
      api.createBucket({
        name: payload.name,
        owner_access_key: payload.ownerAccessKey,
        default_copies: payload.defaultCopies,
        minimum_durable_copies: payload.minimumDurableCopies,
        provider_selection_strategy: payload.providerSelectionStrategy,
        encrypted: payload.encrypted,
      }),
    onSuccess: (bucket) => {
      qc.invalidateQueries({ queryKey: ['buckets'] })
      qc.invalidateQueries({ queryKey: ['bucket', bucket.name] })
      qc.invalidateQueries({ queryKey: ['s3Users'] })
    },
  })
}

export function useUpdateBucketOwner() {
  const qc = useQueryClient()

  return useMutation({
    mutationFn: ({ name, ownerAccessKey }: { name: string; ownerAccessKey: string }) =>
      api.updateBucketOwner(name, ownerAccessKey),
    onSuccess: (bucket) => {
      qc.invalidateQueries({ queryKey: ['buckets'] })
      qc.invalidateQueries({ queryKey: ['bucket', bucket.name] })
      qc.invalidateQueries({ queryKey: ['s3Users'] })
    },
  })
}

export function useUpdateBucketCopyPolicy() {
  const qc = useQueryClient()

  return useMutation({
    mutationFn: ({
      name,
      defaultCopies,
      minimumDurableCopies,
    }: {
      name: string
      defaultCopies?: number | null
      minimumDurableCopies?: number | null
    }) =>
      api.updateBucketCopyPolicy(name, {
        default_copies: defaultCopies,
        minimum_durable_copies: minimumDurableCopies,
      }),
    onSuccess: (bucket) => {
      qc.invalidateQueries({ queryKey: ['buckets'] })
      qc.invalidateQueries({ queryKey: ['bucket', bucket.name] })
    },
  })
}

/**
 * The provider chooser, loaded only while the operator is actually choosing.
 * It reads current provider observations, so it is not worth fetching for a
 * dialog that is closed or set to pick automatically.
 */
export function useReplacementProviderCandidates(bucket: string, dataSetID: number | null, enabled: boolean) {
  return useQuery({
    queryKey: ['replacement-providers', bucket, dataSetID],
    queryFn: () => api.getReplacementProviders(bucket, dataSetID as number),
    enabled: enabled && dataSetID !== null,
    staleTime: 30_000,
    refetchInterval: enabled ? 30_000 : false,
  })
}

export function useStartProviderReplacement() {
  const qc = useQueryClient()

  return useMutation({
    mutationFn: ({
      bucket,
      dataSetID,
      mode,
      providerID,
      clientRequestID,
      priceListFingerprint,
    }: {
      bucket: string
      dataSetID: number
      mode: 'automatic' | 'manual'
      providerID?: string
      clientRequestID: string
      priceListFingerprint: string
    }) =>
      api.startProviderReplacement(bucket, dataSetID, {
        mode,
        client_request_id: clientRequestID,
        price_list_fingerprint: priceListFingerprint,
        ...(mode === 'manual' && providerID ? { provider_id: providerID } : {}),
      }),
    onSuccess: (_, variables) => {
      qc.invalidateQueries({ queryKey: ['bucket', variables.bucket] })
      qc.invalidateQueries({ queryKey: ['buckets'] })
      qc.invalidateQueries({ queryKey: ['tasks'] })
    },
  })
}

export function useWarmStoragePriceList(enabled: boolean) {
  return useQuery({
    queryKey: ['warm-storage-price-list'],
    queryFn: api.getWarmStoragePriceList,
    enabled,
    staleTime: 0,
    refetchInterval: enabled ? 30_000 : false,
    refetchOnWindowFocus: true,
    retry: false,
  })
}

export function useRefreshProvider() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: api.refreshProvider,
    onSettled: () => {
      qc.invalidateQueries({ queryKey: ['replacement-providers'] })
      qc.invalidateQueries({ queryKey: ['observabilityProviders'] })
    },
  })
}

export function useRefreshProviderTiers() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: api.refreshProviderTiers,
    onSettled: () => {
      qc.invalidateQueries({ queryKey: ['replacement-providers'] })
      qc.invalidateQueries({ queryKey: ['observabilityProviders'] })
      qc.invalidateQueries({ queryKey: ['bucket'] })
      qc.invalidateQueries({ queryKey: ['objectProvenance'] })
    },
  })
}

export function useDeleteBucketObject() {
  const qc = useQueryClient()

  return useMutation({
    mutationFn: ({ name, key }: { name: string; key: string }) => api.deleteBucketObject(name, key),
    onSuccess: (_, variables) => {
      qc.invalidateQueries({ queryKey: ['bucket', variables.name] })
      qc.invalidateQueries({ queryKey: ['objects', variables.name] })
      qc.invalidateQueries({ queryKey: ['deletedObjects', variables.name] })
      qc.invalidateQueries({ queryKey: ['objectVersions', variables.name, variables.key] })
    },
  })
}

export function usePermanentDeleteBucketObjectVersion() {
  const qc = useQueryClient()

  return useMutation({
    mutationFn: ({ name, key, versionID }: { name: string; key: string; versionID: string }) =>
      api.permanentlyDeleteBucketObjectVersion(name, { key, version_id: versionID }),
    onSuccess: (_, variables) => {
      qc.invalidateQueries({ queryKey: ['bucket', variables.name] })
      qc.invalidateQueries({ queryKey: ['objects', variables.name] })
      qc.invalidateQueries({ queryKey: ['deletedObjects', variables.name] })
      qc.invalidateQueries({ queryKey: ['objectVersions', variables.name, variables.key] })
      qc.invalidateQueries({ queryKey: ['tasks'] })
      qc.invalidateQueries({ queryKey: ['taskStats'] })
    },
  })
}

export function usePermanentDeleteDeletedBucketObject() {
  const qc = useQueryClient()

  return useMutation({
    mutationFn: ({ name, key, deleteMarkerVersionID }: { name: string; key: string; deleteMarkerVersionID: string }) =>
      api.permanentlyDeleteDeletedBucketObject(name, {
        key,
        delete_marker_version_id: deleteMarkerVersionID,
      }),
    onSuccess: (_, variables) => {
      qc.invalidateQueries({ queryKey: ['bucket', variables.name] })
      qc.invalidateQueries({ queryKey: ['objects', variables.name] })
      qc.invalidateQueries({ queryKey: ['deletedObjects', variables.name] })
      qc.invalidateQueries({ queryKey: ['objectVersions', variables.name, variables.key] })
      qc.invalidateQueries({ queryKey: ['tasks'] })
      qc.invalidateQueries({ queryKey: ['taskStats'] })
    },
  })
}

export function useRestoreBucketObject() {
  const qc = useQueryClient()

  return useMutation({
    mutationFn: ({ name, key, deleteMarkerVersionID }: { name: string; key: string; deleteMarkerVersionID: string }) =>
      api.restoreBucketObject(name, { key, delete_marker_version_id: deleteMarkerVersionID }),
    onSuccess: (_, variables) => {
      qc.invalidateQueries({ queryKey: ['bucket', variables.name] })
      qc.invalidateQueries({ queryKey: ['objects', variables.name] })
      qc.invalidateQueries({ queryKey: ['deletedObjects', variables.name] })
      qc.invalidateQueries({ queryKey: ['objectVersions', variables.name, variables.key] })
    },
  })
}

export function useRestoreBucketObjectVersion() {
  const qc = useQueryClient()

  return useMutation({
    mutationFn: ({
      name,
      key,
      sourceVersionID,
      expectedCurrentVersionID,
    }: {
      name: string
      key: string
      sourceVersionID: string
      expectedCurrentVersionID: string
    }) =>
      api.restoreBucketObjectVersion(name, {
        key,
        version_id: sourceVersionID,
        expected_current_version_id: expectedCurrentVersionID,
      }),
    onSuccess: (_, variables) => {
      qc.invalidateQueries({ queryKey: ['buckets'] })
      qc.invalidateQueries({ queryKey: ['bucket', variables.name] })
      qc.invalidateQueries({ queryKey: ['objects', variables.name] })
      qc.invalidateQueries({ queryKey: ['deletedObjects', variables.name] })
      qc.invalidateQueries({ queryKey: ['objectVersions', variables.name, variables.key] })
      qc.invalidateQueries({ queryKey: ['tasks'] })
      qc.invalidateQueries({ queryKey: ['taskStats'] })
    },
  })
}

export function useTasks(scope: TaskScope, taskType: string, status: string, limit: number, cursor?: number) {
  return useQuery({
    queryKey: ['tasks', scope, taskType, status, limit, cursor],
    queryFn: () => api.getTasks({ scope, type: taskType, status, limit, cursor }),
    refetchInterval: scope === 'work' ? 10_000 : false,
    refetchOnMount: 'always',
    refetchOnWindowFocus: 'always',
  })
}

export function useTaskStats(scope: TaskScope = 'work') {
  return useQuery({
    queryKey: ['taskStats', scope],
    queryFn: () => api.getTaskStats(scope),
    refetchInterval: scope === 'work' ? 10_000 : false,
  })
}

export function useTaskSubject(type: Parameters<typeof api.getTaskSubject>[0], key: string) {
  return useQuery({
    queryKey: ['taskSubjectInfo', type, key],
    queryFn: ({ signal }) => api.getTaskSubject(type, key, signal),
    staleTime: 60_000,
    gcTime: 300_000,
    retry: false,
    refetchInterval: false,
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
  })
}

export function useWallet() {
  return useQuery({
    queryKey: ['wallet'],
    queryFn: api.getWallet,
    staleTime: 10_000,
    refetchInterval: 30_000,
  })
}

export function useFilecoinReadiness(enabled = true) {
  return useQuery({
    queryKey: ['filecoinReadiness'],
    queryFn: api.getFilecoinReadiness,
    enabled,
    staleTime: 60_000,
  })
}

export function useFilecoinPreflight() {
  return useMutation({
    mutationFn: (payload: FilecoinReadinessPreflightPayload) => api.preflightFilecoin(payload),
  })
}

export function useObservabilityProviders(
  params: Pick<ObservabilityListParams, 'status' | 'provider_id' | 'limit' | 'offset'>,
  enabled = true
) {
  return useQuery({
    queryKey: ['observabilityProviders', params],
    queryFn: () => api.getObservabilityProviders(params),
    enabled,
    refetchInterval: 30_000,
  })
}

export function useTestProviderUploadSpeed() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: api.testProviderUploadSpeed,
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ['bucket'] })
      qc.invalidateQueries({ queryKey: ['observabilityProviders'] })
      qc.invalidateQueries({ queryKey: ['uploadSpeedSummary'] })
      qc.invalidateQueries({ queryKey: ['replacement-providers'] })
      qc.invalidateQueries({ queryKey: ['tasks'] })
    },
  })
}

export function useUploadSpeedSummary(enabled = true) {
  return useQuery({
    queryKey: ['uploadSpeedSummary'],
    queryFn: api.getUploadSpeedSummary,
    enabled,
    refetchInterval: (query) => {
      const summary = query.state.data
      return summary && summary.trusted.testing + summary.other.testing > 0 ? 3_000 : 30_000
    },
  })
}

export function useStartAllUploadSpeedTests() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: api.startAllUploadSpeedTests,
    onSettled: () => {
      qc.invalidateQueries({ queryKey: ['bucket'] })
      qc.invalidateQueries({ queryKey: ['uploadSpeedSummary'] })
      qc.invalidateQueries({ queryKey: ['observabilityProviders'] })
      qc.invalidateQueries({ queryKey: ['replacement-providers'] })
      qc.invalidateQueries({ queryKey: ['tasks'] })
    },
  })
}

export function useObservabilityDataSets(params: ObservabilityListParams, enabled = true) {
  return useQuery({
    queryKey: ['observabilityDataSets', params],
    queryFn: () => api.getObservabilityDataSets(params),
    enabled,
    refetchInterval: 30_000,
  })
}

export function useRefreshDataSetStorageHealth() {
  const qc = useQueryClient()

  return useMutation({
    mutationFn: ({ bucket }: { bucket?: string } = {}) => api.refreshDataSetStorageHealth({ bucket }),
    onSuccess: (_, variables) => {
      if (variables?.bucket) qc.invalidateQueries({ queryKey: ['bucket', variables.bucket] })
      qc.invalidateQueries({ queryKey: ['filecoinReadiness'] })
    },
  })
}

export function useWalletOperations(limit = 20) {
  return useQuery({
    queryKey: ['walletOperations', limit],
    queryFn: () => api.getWalletOperations(limit),
    refetchInterval: 15_000,
  })
}

export function useWalletFund() {
  const qc = useQueryClient()

  return useMutation({
    mutationFn: api.fundWallet,
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ['wallet'] })
      qc.invalidateQueries({ queryKey: ['walletOperations'] })
    },
  })
}

export function useWalletWithdraw() {
  const qc = useQueryClient()

  return useMutation({
    mutationFn: api.withdrawWallet,
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ['wallet'] })
      qc.invalidateQueries({ queryKey: ['walletOperations'] })
    },
  })
}

export function useWalletApprove() {
  const qc = useQueryClient()

  return useMutation({
    mutationFn: api.approveWallet,
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ['wallet'] })
      qc.invalidateQueries({ queryKey: ['walletOperations'] })
      qc.invalidateQueries({ queryKey: ['filecoinReadiness'] })
    },
  })
}

export function useSettings() {
  return useQuery({
    queryKey: ['settings'],
    queryFn: api.getSettings,
    refetchInterval: 30_000,
  })
}

export function useUpdateSettings() {
  const qc = useQueryClient()

  return useMutation({
    mutationFn: api.updateSettings,
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ['settings'] })
    },
  })
}

export function useValidateSettings() {
  return useMutation({
    mutationFn: api.validateSettings,
  })
}

export function useS3Users(enabled = true) {
  return useQuery({
    queryKey: ['s3Users'],
    queryFn: api.getS3Users,
    enabled,
    refetchInterval: 30_000,
  })
}

export function useCreateS3User() {
  const qc = useQueryClient()

  return useMutation({
    mutationFn: (payload: { name?: string; role?: S3UserRole }) => api.createS3User(payload),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ['s3Users'] })
    },
  })
}

export function useUpdateS3User() {
  const qc = useQueryClient()

  return useMutation({
    mutationFn: ({ accessKey, ...payload }: { accessKey: string; name?: string; role?: S3UserRole }) =>
      api.updateS3User(accessKey, payload),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ['s3Users'] })
    },
  })
}

export function useRotateS3UserSecret() {
  const qc = useQueryClient()

  return useMutation({
    mutationFn: (accessKey: string) => api.rotateS3UserSecret(accessKey),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ['s3Users'] })
    },
  })
}

export function useDeleteS3User() {
  const qc = useQueryClient()

  return useMutation({
    mutationFn: (accessKey: string) => api.deleteS3User(accessKey),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ['s3Users'] })
      qc.invalidateQueries({ queryKey: ['buckets'] })
    },
  })
}
