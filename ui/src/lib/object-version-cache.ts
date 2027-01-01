import type { QueryClient, QueryFunctionContext, QueryKey } from '@tanstack/svelte-query'
import type {
  DeletedObjectItem,
  DeletedObjectListResponse,
  ObjectItem,
  ObjectListResponse,
  ObjectVersionListResponse,
} from '@/api/client'

type Target = { name: string; key: string }
type ObjectRow = ObjectItem | DeletedObjectItem
type ObjectPage = ObjectListResponse | DeletedObjectListResponse
type ObjectListKey =
  | readonly ['objects', string, string, string, string, number]
  | readonly ['deletedObjects', string, string, string, number]
type HistoryKey = readonly ['objectVersions', string, string, string, number]

function objectPages(client: QueryClient, { name, key }: { name: string; key?: string }) {
  return client.getQueriesData<ObjectPage>({
    predicate: ({ queryKey: [family, bucket, prefix] }) =>
      (family === 'objects' || family === 'deletedObjects') &&
      bucket === name &&
      (key === undefined || (typeof prefix === 'string' && key.startsWith(prefix))),
  })
}

function retireRows(
  client: QueryClient,
  target: Target,
  source: 'upload' | 'write' | 'history',
  stale: (row: ObjectRow, queryKey: QueryKey) => boolean
) {
  for (const [queryKey, page] of objectPages(client, target)) {
    const objects = page?.objects.filter((row) => row.key !== target.key || !stale(row, queryKey))
    const changed = objects?.length !== page?.objects.length
    if (!changed && source === 'history') continue
    if (!changed && source === 'upload') {
      if (client.getQueryState(queryKey)?.fetchStatus !== 'fetching' || !covers(queryKey, target.key)) continue
    }
    const exact = { queryKey, exact: true }
    void client.cancelQueries(exact)
    if (changed) client.setQueryData(queryKey, { ...page, objects })
    void client.invalidateQueries(exact)
  }
}

function listedVersion(row: ObjectRow) {
  return 'current_version_id' in row
    ? row.current_version_id
    : row.delete_marker_version_id + ':' + row.restore_version_id
}

// PostgreSQL COLLATE "C" orders UTF-8 keys by code point, including supplementary characters.
function afterMarker(key: string, marker: string) {
  for (let i = 0; i < key.length && i < marker.length; i++) {
    // biome-ignore lint/style/noNonNullAssertion: The loop bounds keep both offsets in range.
    const difference = key.codePointAt(i)! - marker.codePointAt(i)!
    if (difference) return difference > 0
  }
  return key.length > marker.length
}

function covers(queryKey: QueryKey, key: string, page?: ObjectPage) {
  const [family, , prefix] = queryKey
  const delimiter = family === 'objects' ? queryKey[3] : ''
  const after = family === 'objects' ? queryKey[4] : queryKey[3]
  if (typeof prefix !== 'string' || !key.startsWith(prefix)) return false
  if (typeof after === 'string' && !afterMarker(key, after)) return false
  if (delimiter === '/' && (key === prefix || key.includes(delimiter, prefix.length))) return false
  return !page?.has_more || (page.next_marker !== undefined && !afterMarker(key, page.next_marker))
}

export function withObjectListConsistency<T extends ObjectPage>(read: (context: QueryFunctionContext) => Promise<T>) {
  return async (context: QueryFunctionContext<ObjectListKey>) => {
    const { client, queryKey, signal } = context
    const page = await read(context)
    if (signal.aborted) return page

    const [family, name] = queryKey
    const latest = new Map<string, ObjectRow>(page.objects.map((row) => [row.key, row]))
    for (const [key, cached] of objectPages(client, { name })) {
      if (!cached || key === queryKey) continue
      const reconcile = (row: ObjectRow) => {
        const current = latest.get(row.key)
        if (key[0] !== family) return current ? undefined : row
        if (!current) return covers(queryKey, row.key, page) ? undefined : row
        return listedVersion(current) === listedVersion(row) ? row : current
      }
      if (!cached.objects.some((row) => reconcile(row) !== row)) continue
      const objects = cached.objects.flatMap((row) => reconcile(row) ?? [])
      client.setQueryData(key, { ...cached, objects }, { updatedAt: 0 })
    }
    return page
  }
}

export type PreviousVersionPage = {
  cursor: string
  currentID?: string
  dataIDs: string[]
}

export function previousPagesExclude(
  pages: readonly PreviousVersionPage[],
  currentID: string | undefined,
  versionID?: string
) {
  return pages.every(
    (page) =>
      currentID !== undefined &&
      page.currentID === currentID &&
      (versionID === undefined ? !page.dataIDs.length : !page.dataIDs.includes(versionID))
  )
}

export function prepareObjectVersionRead(
  client: QueryClient,
  queryKey: HistoryKey,
  previousPages: readonly PreviousVersionPage[]
) {
  const [, name, key] = queryKey
  const target = { name, key }
  const previous = client.getQueryData<ObjectVersionListResponse>(queryKey)
  const listed = new Map<QueryKey, string>()
  for (const [pageKey, list] of objectPages(client, target)) {
    const row = list?.objects.find((item) => item.key === key)
    if (row) listed.set(pageKey, listedVersion(row))
  }
  return (page: ObjectVersionListResponse) => {
    if (!listed.size) return
    const coversLatest =
      (!page.has_more || page.versions.some((version) => !version.is_delete_marker)) &&
      previousPagesExclude(previousPages, page.current_version_id)
    retireRows(client, target, 'history', (row, pageKey) => {
      if (listed.get(pageKey) !== listedVersion(row)) return false
      if (!page.current_version_id) return coversLatest && !page.versions.length
      if ('current_version_id' in row) return row.current_version_id !== page.current_version_id
      if (row.delete_marker_version_id !== page.current_version_id) return true
      const hasSource = (data: ObjectVersionListResponse) =>
        data.versions.some((version) => version.version_id === row.restore_version_id)
      return (
        !hasSource(page) &&
        (coversLatest || (previous?.current_version_id === page.current_version_id && hasSource(previous)))
      )
    })
  }
}

function retireListings(
  client: QueryClient,
  target: Target,
  source: 'upload' | 'write',
  stale: (id: string | undefined) => boolean
) {
  void client.resetQueries({
    queryKey: ['objectVersions', target.name, target.key],
    predicate: ({ queryKey }) => stale(client.getQueryData<ObjectVersionListResponse>(queryKey)?.current_version_id),
  })
  retireRows(client, target, source, (row) =>
    stale('current_version_id' in row ? row.current_version_id : row.delete_marker_version_id)
  )
}

export function retirePreviousVersion(
  client: QueryClient,
  name: string,
  { key, version_id: currentID }: { key: string; version_id: string | null },
  source: 'upload' | 'write' = 'upload'
) {
  retireListings(client, { name, key }, source, (id) => id !== currentID)
}

export function retireRejectedVersion(client: QueryClient, target: Target, rejectedID: string) {
  // A conflict invalidates the reviewed version, but a newer read may already have replaced it.
  retireListings(client, target, 'write', (id) => !id || id === rejectedID)
}

export function retireObjectVersion(client: QueryClient, target: Target & { versionID: string }) {
  const { name, key, versionID } = target
  retireRows(client, target, 'write', (row) =>
    'current_version_id' in row ? row.current_version_id === versionID : row.restore_version_id === versionID
  )
  const history = { queryKey: ['objectVersions', name, key] }
  void client.cancelQueries(history)
  client.setQueriesData<ObjectVersionListResponse>(history, (page) => {
    if (!page) return
    const versions = page.versions.filter((row) => row.version_id !== versionID)
    const current = page.current_version_id === versionID
    if (current || versions.length !== page.versions.length)
      return { ...page, versions, current_version_id: current ? undefined : page.current_version_id }
  })
  void client.invalidateQueries(history)
}
