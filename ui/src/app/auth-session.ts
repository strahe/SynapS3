import type { QueryClient } from '@tanstack/svelte-query'
import { createContext } from 'svelte'
import { APIError, type AuthSession, api, getAdminAuthEpoch, setAdminCSRFToken } from '../api/client'

export const [getPendingLogout, setPendingLogout] = createContext<() => Promise<void> | undefined>()

export function createPendingLogouts() {
  const pending = new Set<number | 'verification'>()
  const waiting = new Set<() => void>()

  function clear() {
    pending.clear()
    for (const resolve of waiting) resolve()
    waiting.clear()
  }

  return {
    wait: () => (pending.size ? new Promise<void>((resolve) => waiting.add(resolve)) : undefined),
    start: (id: number | 'verification') => pending.add(id),
    has: (id: number | 'verification') => pending.has(id),
    finish(id: number | 'verification') {
      if (pending.delete(id) && !pending.size) clear()
    },
    clear,
  }
}

export const authSessionQueryOptions = {
  staleTime: 5 * 60 * 1000,
  refetchOnWindowFocus: false,
} as const

function clearDashboardData(queryClient: QueryClient) {
  const mutations = queryClient.getMutationCache()
  for (const mutation of mutations.findAll({ status: 'pending' })) mutation.setOptions({})
  mutations.clear()
  queryClient.removeQueries({
    predicate: (query) => query.queryKey[0] !== 'authSession',
  })
}

export async function verifyLocalAuthSession(queryClient: QueryClient, signal: AbortSignal) {
  const epoch = getAdminAuthEpoch()
  const session = await api.getAuthSession({ signal })
  if (!signal.aborted && epoch !== getAdminAuthEpoch()) clearDashboardData(queryClient)
  return session
}

export function clearLocalAuthSession(queryClient: QueryClient) {
  setAdminCSRFToken('')
  void queryClient.cancelQueries()
  clearDashboardData(queryClient)
  queryClient.setQueryData(['authSession'], null)
}

export function storeLocalAuthSession(queryClient: QueryClient, session: AuthSession) {
  void queryClient.cancelQueries({ queryKey: ['authSession'] })
  queryClient.setQueryData(['authSession'], session)
}

export function authSessionContentKind(data: AuthSession | null | undefined, error: unknown) {
  if (data === null || (error instanceof APIError && error.status === 401)) return 'login'
  if (data) return 'authenticated'
  if (error) return 'unavailable'
  return 'loading'
}

export async function logoutLocalAuthSession(
  queryClient: QueryClient,
  renewal: { stop: () => Promise<void>; resume: () => void },
  onSignedOut?: () => void
) {
  const epoch = getAdminAuthEpoch()
  try {
    await Promise.all([renewal.stop(), queryClient.cancelQueries({ queryKey: ['authSession'] })])
    if (epoch !== getAdminAuthEpoch()) return
    await api.logout()
    clearLocalAuthSession(queryClient)
  } catch (error) {
    if (epoch !== getAdminAuthEpoch()) return
    renewal.resume()
    throw error
  }
  onSignedOut?.()
}
