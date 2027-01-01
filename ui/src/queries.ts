import {
  type CreateMutationOptions,
  createMutation,
  type QueryClient,
  queryOptions,
  useQueryClient,
} from '@tanstack/svelte-query'
import {
  api,
  type CommitBatchStatus,
  type ObjectProvenance,
  type ObservabilityListParams,
  type ProviderUploadSpeedTest,
  type S3UserRole,
  type TaskScope,
} from '@/api/client'
import { refreshAfterEvent } from '@/lib/event-refresh'
import {
  type PreviousVersionPage,
  prepareObjectVersionRead,
  retireObjectVersion,
  retirePreviousVersion,
  withObjectListConsistency,
} from '@/lib/object-version-cache'
import { withUploadProgress } from '@/lib/upload-progress-events'
import { refreshConfirmedApprovals } from '@/lib/wallet-operation-events'

export const queries = {
  settings: () =>
    queryOptions({
      queryKey: ['settings'],
      queryFn: ({ signal }) => api.getSettings(signal),
      refetchInterval: 30_000,
    }),
  filecoinReadiness: (enabled = true) =>
    queryOptions({
      queryKey: ['filecoinReadiness'],
      queryFn: ({ signal }) => api.getFilecoinReadiness(signal),
      enabled,
      staleTime: 60_000,
    }),
  overview: () =>
    queryOptions({
      queryKey: ['overview'],
      queryFn: ({ signal }) => api.getOverview(signal),
      refetchInterval: 10_000,
    }),
  monitoring: () =>
    queryOptions({
      queryKey: ['monitoring'],
      queryFn: ({ signal }) => api.getMonitoring(signal),
      staleTime: 15_000,
      refetchInterval: 15_000,
    }),
  commitBatches: (status?: CommitBatchStatus, cursor?: string) =>
    queryOptions({
      queryKey: ['commitBatches', status, cursor],
      queryFn: ({ signal }) => api.getCommitBatches({ status, cursor, limit: 20 }, signal),
      refetchInterval: 10_000,
    }),
  commitBatch: (id: string | null) =>
    queryOptions({
      queryKey: ['commitBatch', id],
      queryFn: ({ signal }) => api.getCommitBatch(id ?? '', signal),
      enabled: id !== null,
      refetchInterval: 10_000,
    }),
  tasks: (scope: TaskScope, type: string, status: string, limit: number, cursor?: number) =>
    queryOptions({
      queryKey: ['tasks', scope, type, status, limit, cursor],
      queryFn: ({ signal }) => api.getTasks({ scope, type, status, limit, cursor }, signal),
      refetchInterval: scope === 'work' ? 10_000 : false,
      refetchOnMount: 'always',
      refetchOnWindowFocus: 'always',
    }),
  taskSubject: (type: Parameters<typeof api.getTaskSubject>[0], key: string) =>
    queryOptions({
      queryKey: ['taskSubjectInfo', type, key],
      queryFn: ({ signal }) => api.getTaskSubject(type, key, signal),
      staleTime: 60_000,
      gcTime: 300_000,
      retry: false,
      refetchOnWindowFocus: false,
      refetchOnReconnect: false,
    }),
  s3Users: (enabled = true) =>
    queryOptions({
      queryKey: ['s3Users'],
      queryFn: ({ signal }) => api.getS3Users(signal),
      enabled,
      refetchInterval: 30_000,
    }),
  buckets: () =>
    queryOptions({
      queryKey: ['buckets'],
      queryFn: ({ signal }) => api.getBuckets(signal),
      refetchInterval: 15_000,
    }),
  bucket: (name: string) =>
    queryOptions({
      queryKey: ['bucket', name],
      queryFn: ({ signal }) => api.getBucket(name, signal),
      enabled: Boolean(name),
      refetchInterval: 15_000,
    }),
  bucketObjects: (name: string, prefix: string, after: string, limit = 50, delimiter = '/', enabled = true) =>
    queryOptions({
      queryKey: ['objects', name, prefix, delimiter, after, limit],
      queryFn: withObjectListConsistency(
        withUploadProgress((signal) => api.getBucketObjects(name, { prefix, delimiter, after, limit }, signal))
      ),
      enabled: Boolean(name && enabled),
      refetchInterval: 15_000,
    }),
  deletedBucketObjects: (name: string, prefix: string, after: string, limit = 50, enabled = true) =>
    queryOptions({
      queryKey: ['deletedObjects', name, prefix, after, limit],
      queryFn: withObjectListConsistency(({ signal }) =>
        api.getBucketDeletedObjects(name, { prefix, after, limit }, signal)
      ),
      enabled: Boolean(name && enabled),
      refetchInterval: 15_000,
    }),
  bucketObjectVersions: (
    name: string,
    key: string,
    previousPages: readonly PreviousVersionPage[],
    limit = 50,
    enabled = true
  ) => {
    const versionMarker = previousPages.at(-1)?.cursor ?? ''
    const queryKey = ['objectVersions', name, key, versionMarker, limit] as const
    const read = withUploadProgress((signal) =>
      api.getBucketObjectVersions(name, { key, version_marker: versionMarker, limit }, signal)
    )
    return queryOptions({
      queryKey,
      queryFn: async (context) => {
        const reconcile = prepareObjectVersionRead(context.client, queryKey, previousPages)
        const page = await read(context)
        if (!context.signal.aborted) reconcile(page)
        return page
      },
      enabled: Boolean(name && key && enabled),
      refetchInterval: 15_000,
    })
  },
  bucketStorageRiskVersions: (
    name: string,
    params: Parameters<typeof api.getBucketStorageRiskVersions>[1],
    enabled = true
  ) =>
    queryOptions({
      queryKey: ['bucketStorageRiskVersions', name, params],
      queryFn: ({ signal }) => api.getBucketStorageRiskVersions(name, params, signal),
      enabled: Boolean(name && enabled),
      refetchInterval: 15_000,
    }),
  objectStatusDetail: (name: string, versionId: string, enabled = true) =>
    queryOptions({
      queryKey: ['objectStatusDetail', name, versionId],
      queryFn: withUploadProgress((signal) => api.getObjectStatusDetail(name, versionId, signal)),
      enabled: Boolean(name && versionId && enabled),
      staleTime: Infinity,
    }),
  objectProvenance: (name: string, versionId: string, enabled = true) =>
    queryOptions<ObjectProvenance>({
      queryKey: ['objectProvenance', name, versionId],
      queryFn: withUploadProgress((signal) => api.getObjectProvenance(name, versionId, signal)),
      enabled: Boolean(name && versionId && enabled),
      staleTime: 0,
      refetchInterval: ({ state: { data } }) => (data && data.success_copies >= data.requested_copies ? false : 1_000),
    }),
  replacementProviderCandidates: (bucket: string, dataSetID: number | null) =>
    queryOptions({
      queryKey: ['replacement-providers', bucket, dataSetID],
      queryFn: ({ signal }) => api.getReplacementProviders(bucket, dataSetID ?? 0, signal),
      enabled: dataSetID !== null,
      staleTime: 30_000,
      refetchInterval: 30_000,
    }),
  warmStoragePriceList: (enabled: boolean) =>
    queryOptions({
      queryKey: ['warm-storage-price-list'],
      queryFn: ({ signal }) => api.getWarmStoragePriceList(signal),
      enabled,
      staleTime: 0,
      refetchInterval: 30_000,
      retry: false,
    }),
  observabilityProviders: (
    params: Pick<ObservabilityListParams, 'status' | 'provider_id' | 'limit' | 'offset'>,
    enabled = true
  ) =>
    queryOptions({
      queryKey: ['observabilityProviders', params],
      queryFn: ({ signal }) => api.getObservabilityProviders(params, signal),
      enabled,
      refetchInterval: 30_000,
    }),
  observabilityDataSets: (params: ObservabilityListParams, enabled = true) =>
    queryOptions({
      queryKey: ['observabilityDataSets', params],
      queryFn: ({ signal }) => api.getObservabilityDataSets(params, signal),
      enabled,
      refetchInterval: 30_000,
    }),
  uploadSpeedSummary: (enabled = true) =>
    queryOptions({
      queryKey: ['uploadSpeedSummary'],
      queryFn: ({ signal }) => api.getUploadSpeedSummary(signal),
      enabled,
      refetchInterval: ({ state: { data } }) =>
        data && data.trusted.testing + data.other.testing > 0 ? 3_000 : 30_000,
    }),
  wallet: () =>
    queryOptions({
      queryKey: ['wallet'],
      queryFn: ({ signal }) => api.getWallet(signal),
      staleTime: 10_000,
      refetchInterval: 30_000,
    }),
  walletOperations: (limit = 20) =>
    queryOptions({
      queryKey: ['walletOperations', limit],
      queryFn: async ({ client, signal }) => {
        const history = await api.getWalletOperations(limit, signal)
        if (!signal.aborted) refreshConfirmedApprovals(client, history.operations)
        return history
      },
      refetchInterval: 15_000,
    }),
}

export function invalidate(client: QueryClient, ...keys: (string | readonly unknown[])[]) {
  for (const key of keys) void client.invalidateQueries({ queryKey: typeof key === 'string' ? [key] : key })
}

function objectChanged(client: QueryClient, { name, key }: ObjectTarget, versionID: string | null) {
  retirePreviousVersion(client, name, { key, version_id: versionID }, 'write')
  invalidate(client, ['bucket', name])
}

export type ObjectTarget = { name: string; key: string }
export type ObjectVersionTarget = ObjectTarget & { versionID: string }
type Replacement = {
  bucket: string
  dataSetID: number
  payload: Parameters<typeof api.startProviderReplacement>[2]
}

function change<T, V = void>(
  mutationFn: (variables: V) => Promise<T>,
  onSuccess: (client: QueryClient, data: T, variables: V) => void | Promise<void>,
  options?: Pick<CreateMutationOptions, 'mutationKey' | 'gcTime'>
) {
  const client = useQueryClient()
  return createMutation(() => ({
    mutationFn,
    ...options,
    onSuccess: (data, variables) => onSuccess(client, data, variables),
  }))
}

const ownerChanged = (client: QueryClient, bucket: { name: string }) =>
  invalidate(client, 'buckets', ['bucket', bucket.name], 's3Users')

async function speedChanged(client: QueryClient) {
  invalidate(client, 'bucket', 'uploadSpeedSummary')
  refreshAfterEvent(client, ['tasks'])
  await Promise.all(
    ['observabilityProviders', 'replacement-providers'].map(async (family) => {
      const queryKey = [family]
      // A cache miss cannot be patched. Its first read may predate the accepted test.
      await client.cancelQueries({
        queryKey,
        fetchStatus: 'fetching',
        predicate: (query) => query.state.data === undefined,
      })
      await client.invalidateQueries({ queryKey })
    })
  )
}

function speedTestStarted(
  client: QueryClient,
  result: Awaited<ReturnType<typeof api.testProviderUploadSpeed>>,
  id: string
) {
  function updated<T extends { upload_speed_test?: ProviderUploadSpeedTest }>(rows: T[], matches: (row: T) => boolean) {
    const index = rows.findIndex(matches)
    const provider = rows[index]
    if (!provider) return
    const test = provider.upload_speed_test
    return rows.with(index, {
      ...provider,
      upload_speed_testable: false,
      upload_speed_test: { ...test, state: result.state, sample_bytes: test?.sample_bytes ?? 0, retryable: false },
    })
  }
  client.setQueriesData<Awaited<ReturnType<typeof api.getObservabilityProviders>>>(
    { queryKey: ['observabilityProviders'] },
    (page) => {
      const items = page && updated(page.items, (item) => item.facts.provider_id === id)
      if (items && page) return { ...page, items }
    }
  )
  client.setQueriesData<Awaited<ReturnType<typeof api.getReplacementProviders>>>(
    { queryKey: ['replacement-providers'] },
    (page) => {
      const providers = page && updated(page.providers, (item) => item.provider_id === id)
      if (providers) return { providers }
    }
  )
  return speedChanged(client)
}

const usersChanged = (client: QueryClient) => invalidate(client, 's3Users')
const walletChanged = (client: QueryClient) => invalidate(client, 'wallet', 'walletOperations')

export const mutations = {
  updateSettings: () => change(api.updateSettings, (client) => client.invalidateQueries({ queryKey: ['settings'] })),
  retryTask() {
    const client = useQueryClient()
    return createMutation(() => ({
      mutationKey: ['retryTask'],
      mutationFn: api.retryTask,
      onSettled: () => {
        refreshAfterEvent(client, ['tasks'])
        invalidate(
          client,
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
          'taskEvents'
        )
      },
    }))
  },
  createBucket: () => change(api.createBucket, ownerChanged),
  updateBucketOwner: () =>
    change(
      ({ name, ownerAccessKey }: { name: string; ownerAccessKey: string }) =>
        api.updateBucketOwner(name, ownerAccessKey),
      ownerChanged
    ),
  updateBucketCopyPolicy: () =>
    change(
      ({ name, policy }: { name: string; policy: Parameters<typeof api.updateBucketCopyPolicy>[1] }) =>
        api.updateBucketCopyPolicy(name, policy),
      (client, bucket) => {
        invalidate(client, 'buckets')
        return client.invalidateQueries({ queryKey: ['bucket', bucket.name] })
      }
    ),
  startProviderReplacement: () =>
    change(
      ({ bucket, dataSetID, payload }: Replacement) => api.startProviderReplacement(bucket, dataSetID, payload),
      (client, _, { bucket }) => invalidate(client, ['bucket', bucket], 'buckets', 'tasks'),
      { mutationKey: ['startProviderReplacement'] }
    ),
  deleteBucketObject: () =>
    change(
      ({ name, key }: ObjectTarget) => api.deleteBucketObject(name, key),
      (client, marker, target) => objectChanged(client, target, marker.delete_marker_version_id),
      { mutationKey: ['deleteBucketObject'] }
    ),
  permanentDeleteBucketObjectVersion: () =>
    change(
      ({ name, key, versionID }: ObjectVersionTarget) =>
        api.permanentlyDeleteBucketObjectVersion(name, { key, version_id: versionID }),
      (client, _, target) => {
        retireObjectVersion(client, target)
        invalidate(client, ['bucket', target.name], 'tasks')
      },
      { mutationKey: ['objectVersion', 'delete'] }
    ),
  permanentDeleteDeletedBucketObject: () =>
    change(
      ({ name, key, deleteMarkerVersionID }: ObjectTarget & { deleteMarkerVersionID: string }) =>
        api.permanentlyDeleteDeletedBucketObject(name, { key, delete_marker_version_id: deleteMarkerVersionID }),
      (client, _, target) => {
        objectChanged(client, target, null)
        invalidate(client, 'tasks')
      },
      { mutationKey: ['trash', 'delete'] }
    ),
  restoreBucketObject: () =>
    change(
      ({ name, key, deleteMarkerVersionID }: ObjectTarget & { deleteMarkerVersionID: string }) =>
        api.restoreBucketObject(name, { key, delete_marker_version_id: deleteMarkerVersionID }),
      (client, restored, target) => objectChanged(client, target, restored.restored_version_id),
      { mutationKey: ['trash', 'restore'] }
    ),
  restoreBucketObjectVersion: () =>
    change(
      ({
        name,
        key,
        versionID,
        expectedCurrentVersionID,
      }: ObjectVersionTarget & { expectedCurrentVersionID: string }) =>
        api.restoreBucketObjectVersion(name, {
          key,
          version_id: versionID,
          expected_current_version_id: expectedCurrentVersionID,
        }),
      (client, restored, target) => {
        objectChanged(client, target, restored.version_id)
        invalidate(client, 'tasks', 'buckets')
      },
      { mutationKey: ['objectVersion', 'restore'] }
    ),
  refreshProvider() {
    const client = useQueryClient()
    return createMutation(() => ({
      mutationFn: api.refreshProvider,
      onSettled: () => invalidate(client, 'replacement-providers', 'observabilityProviders'),
    }))
  },
  refreshProviderTiers() {
    const client = useQueryClient()
    return createMutation(() => ({
      mutationFn: api.refreshProviderTiers,
      onSettled: () =>
        invalidate(client, 'replacement-providers', 'observabilityProviders', 'bucket', 'objectProvenance'),
    }))
  },
  testProviderUploadSpeed: () =>
    change(api.testProviderUploadSpeed, speedTestStarted, {
      mutationKey: ['testProviderUploadSpeed'],
    }),
  startAllUploadSpeedTests() {
    const client = useQueryClient()
    return createMutation(() => ({ mutationFn: api.startAllUploadSpeedTests, onSettled: () => speedChanged(client) }))
  },
  refreshDataSetStorageHealth: () =>
    change(
      (params: { bucket?: string } = {}) => api.refreshDataSetStorageHealth(params),
      (client, _, params) => {
        if (params?.bucket) invalidate(client, ['bucket', params.bucket])
        invalidate(client, 'filecoinReadiness')
      }
    ),
  walletFund: () => change(api.fundWallet, walletChanged),
  walletWithdraw: () => change(api.withdrawWallet, walletChanged),
  walletApprove: () =>
    change(api.approveWallet, (client) => {
      walletChanged(client)
      invalidate(client, 'filecoinReadiness')
    }),
  createS3User: () => change(api.createS3User, usersChanged, { gcTime: 0 }),
  updateS3User: () =>
    change(
      ({ accessKey, ...data }: { accessKey: string; name?: string; role?: S3UserRole }) =>
        api.updateS3User(accessKey, data),
      usersChanged
    ),
  rotateS3UserSecret: () => change(api.rotateS3UserSecret, usersChanged, { gcTime: 0 }),
  deleteS3User: () =>
    change(api.deleteS3User, (client) => invalidate(client, 's3Users', 'buckets'), { mutationKey: ['deleteS3User'] }),
}
