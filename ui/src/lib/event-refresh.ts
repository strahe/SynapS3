import { isCancelledError, type QueryClient, type QueryKey } from '@tanstack/svelte-query'

const pendingRefresh = new WeakSet<Promise<unknown>>()

export function refreshAfterEvent(client: QueryClient, queryKey: QueryKey) {
  const cache = client.getQueryCache()
  for (const query of cache.findAll({ queryKey, type: 'active' })) {
    const pending = query.promise
    if (!pending || pendingRefresh.has(pending)) continue

    // The running request may have read an older snapshot. Coalesce events into one follow-up.
    pendingRefresh.add(pending)
    const refresh = () => {
      if (cache.get(query.queryHash) !== query || query.promise) return
      void client.invalidateQueries({ queryKey: query.queryKey, exact: true }, { cancelRefetch: false })
    }
    void pending.then(refresh, (error) => {
      if (!isCancelledError(error)) refresh()
    })
  }
  void client.invalidateQueries({ queryKey }, { cancelRefetch: false })
}
