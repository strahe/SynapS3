import type { QueryClient, QueryFunctionContext } from '@tanstack/svelte-query'
import type {
  ObjectItem,
  ObjectListResponse,
  ObjectProvenance,
  ObjectStatusDetail,
  ObjectVersionItem,
  ObjectVersionListResponse,
  UploadTransferProgress,
} from '@/api/client'
import { refreshAfterEvent } from './event-refresh'

interface UploadProgressEventPayload {
  topic?: string
  task_id?: number
  version_id?: string
  bucket_name?: string
  object_key?: string
  progress?: UploadTransferProgress
}

interface UploadStateChangedEventPayload {
  topic?: string
  task_id?: number
  version_id?: string
  bucket_name?: string
  object_key?: string
}

export function applyUploadProgressEventData(queryClient: QueryClient, raw: string) {
  let payload: UploadProgressEventPayload
  try {
    payload = JSON.parse(raw) as UploadProgressEventPayload
  } catch {
    return
  }
  if (payload.topic !== 'upload_progress_updated' || !payload.version_id || !payload.progress) {
    return
  }
  if (payload.progress.scope === 'cache_restore_store') {
    if (payload.bucket_name) {
      refreshAfterEvent(queryClient, ['objectProvenance', payload.bucket_name, payload.version_id])
    }
    return
  }
  applyUploadProgressUpdate(queryClient, payload)
}

export function applyUploadStateChangedEventData(queryClient: QueryClient, raw: string) {
  let payload: UploadStateChangedEventPayload
  try {
    payload = JSON.parse(raw) as UploadStateChangedEventPayload
  } catch {
    return
  }
  if (payload.topic !== 'upload_state_changed') return

  if (payload.bucket_name) {
    refreshAfterEvent(queryClient, ['objects', payload.bucket_name])
    if (payload.object_key) {
      refreshAfterEvent(queryClient, ['objectVersions', payload.bucket_name, payload.object_key])
    }
    if (payload.version_id) {
      refreshAfterEvent(queryClient, ['objectStatusDetail', payload.bucket_name, payload.version_id])
      refreshAfterEvent(queryClient, ['objectProvenance', payload.bucket_name, payload.version_id])
    }
  } else {
    refreshAfterEvent(queryClient, ['objects'])
    refreshAfterEvent(queryClient, ['objectVersions'])
    refreshAfterEvent(queryClient, ['objectStatusDetail'])
    refreshAfterEvent(queryClient, ['objectProvenance'])
  }
  refreshAfterEvent(queryClient, ['tasks'])
  refreshAfterEvent(queryClient, payload.task_id ? ['task', payload.task_id] : ['task'])
}

type UploadRow = ObjectItem | ObjectVersionItem | ObjectStatusDetail | ObjectProvenance

function versionId(row: UploadRow) {
  return 'current_version_id' in row ? row.current_version_id : row.version_id
}

type ProgressUpdate = { progress: UploadTransferProgress; progressTaskID?: number }

type InFlightRead = {
  bucket: string
  events: Map<string, ProgressUpdate>
}

const reading = new WeakMap<QueryClient, Set<InFlightRead>>()

function applyUploadProgressUpdate(queryClient: QueryClient, payload: UploadProgressEventPayload) {
  const { bucket_name: bucket, version_id: version, progress } = payload
  if (!version || progress?.scope !== 'ingress_store') return

  const incoming = payload.task_id == null ? { progress } : { progress, progressTaskID: payload.task_id }

  // A first read may not have a cache row yet. Keep only events seen during that read.
  for (const read of reading.get(queryClient) ?? []) {
    if (bucket && bucket !== read.bucket) continue
    const previous = read.events.get(version)
    if (!previous || acceptsProgress(previous, incoming)) read.events.set(version, incoming)
  }

  const events = new Map([[version, incoming]])
  for (const family of ['objects', 'objectVersions', 'objectStatusDetail', 'objectProvenance']) {
    const queryKey = bucket ? [family, bucket] : [family]
    for (const [key, page] of queryClient.getQueriesData<UploadSnapshot>({ queryKey })) {
      if (!page) continue
      const next = reconcileProgress(page, events, () => refreshAfterEvent(queryClient, key))
      if (next !== page) queryClient.setQueryData(key, next)
    }
  }
}

type UploadSnapshot = ObjectListResponse | ObjectVersionListResponse | ObjectStatusDetail | ObjectProvenance

function isDetail(snapshot: UploadSnapshot): snapshot is ObjectStatusDetail | ObjectProvenance {
  return 'version_id' in snapshot
}

export function withUploadProgress<T extends UploadSnapshot>(read: (signal: AbortSignal) => Promise<T>) {
  return async ({ client, queryKey, signal }: QueryFunctionContext): Promise<T> => {
    const active = reading.get(client) ?? new Set<InFlightRead>()
    const request: InFlightRead = { bucket: String(queryKey[1]), events: new Map() }
    reading.set(client, active)
    active.add(request)
    let snapshot: T
    try {
      snapshot = await read(signal)
    } finally {
      active.delete(request)
    }
    if (!request.events.size) return snapshot
    return reconcileProgress(snapshot, request.events, () => refreshAfterEvent(client, queryKey))
  }
}

function reconcileProgress<T extends UploadSnapshot>(
  snapshot: T,
  events: Map<string, ProgressUpdate>,
  refresh: () => void
): T {
  let changed = false
  let uncertain = false
  const apply = <R extends UploadRow & Partial<ProgressUpdate>>(row: R): R => {
    if (row.status !== 'uploading') return row
    const update = events.get(versionId(row))
    if (!update) return row
    const previous = row.progress
    // HTTP has no task ID and only second precision. One fresh read settles a conflicting live sample.
    if (
      previous?.scope === 'ingress_store' &&
      !previous.done &&
      row.progressTaskID == null &&
      update.progressTaskID != null &&
      previous.updated_at === update.progress.updated_at &&
      (previous.attempt !== update.progress.attempt || previous.uploaded_bytes !== update.progress.uploaded_bytes)
    ) {
      uncertain = true
    } else if (!acceptsProgress(row, update)) return row
    changed = true
    return { ...row, ...update }
  }
  const next = isDetail(snapshot)
    ? apply(snapshot)
    : 'objects' in snapshot
      ? { ...snapshot, objects: snapshot.objects.map(apply) }
      : { ...snapshot, versions: snapshot.versions.map(apply) }
  if (uncertain) refresh()
  return changed ? next : snapshot
}

function acceptsProgress(current: Partial<ProgressUpdate>, incoming: ProgressUpdate) {
  const previous = current.progress
  if (!previous) return true
  if (previous.scope !== 'ingress_store') return false
  const next = incoming.progress
  const delta = Date.parse(next.updated_at) - Date.parse(previous.updated_at)
  if (delta < 0) return false
  // Attempts and byte counts restart when another task takes over the same version.
  if (current.progressTaskID != null && incoming.progressTaskID != null) {
    if (current.progressTaskID !== incoming.progressTaskID) return true
  } else if (delta > 0 && !previous.done) return true
  if (next.attempt !== previous.attempt) return next.attempt > previous.attempt
  return (!previous.done || next.done) && next.uploaded_bytes >= previous.uploaded_bytes
}
