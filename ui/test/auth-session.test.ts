import { MutationObserver, QueryClient } from '@tanstack/svelte-query'
import { afterEach, expect, test, vi } from 'vitest'
import { APIError, type AuthSession, api, setAdminCSRFToken } from '@/api/client'
import {
  authSessionContentKind,
  authSessionQueryOptions,
  clearLocalAuthSession,
  logoutLocalAuthSession,
  storeLocalAuthSession,
} from '@/app/auth-session'
import { createAuthSessionRenewal } from '@/lib/auth-session-renewal'

const session: AuthSession = {
  username: 'admin',
  csrf_token: 'current',
  expires_at: '2030-01-01T00:00:00Z',
  refresh_after: '2020-01-01T00:00:00Z',
}
const key = ['authSession']
const client = new QueryClient()

afterEach(() => {
  setAdminCSRFToken('')
  client.clear()
  vi.restoreAllMocks()
})

test('ending a session aborts reads, clears domain data and returns to login', async () => {
  client.setQueryData(key, session)
  client.setQueryData(['buckets'], ['personal'])
  const pending = Promise.withResolvers<string>()
  let signal: AbortSignal | undefined
  const read = client.fetchQuery({
    queryKey: ['overview'],
    queryFn: (ctx) => {
      signal = ctx.signal
      return pending.promise
    },
  })
  clearLocalAuthSession(client)
  expect(signal?.aborted).toBe(true)
  pending.resolve('late data')
  await expect(read).rejects.toBeDefined()
  expect(client.getQueryData(key)).toBeNull()
  expect(
    client
      .getQueryCache()
      .getAll()
      .map((q) => q.queryKey)
  ).toEqual([key])
})

test('ending a session detaches mutation callbacks before a replacement login', async () => {
  const started = Promise.withResolvers<void>()
  const result = Promise.withResolvers<string>()
  const publish = vi.fn()
  const refresh = vi.fn()
  const write = new MutationObserver(client, {
    mutationFn: () => {
      started.resolve()
      return result.promise
    },
    onSuccess: publish,
    onSettled: refresh,
  }).mutate(undefined)
  await started.promise
  clearLocalAuthSession(client)
  storeLocalAuthSession(client, session)
  result.resolve('previous batch')
  await write
  expect(client.getMutationCache().getAll()).toHaveLength(0)
  expect(publish).not.toHaveBeenCalled()
  expect(refresh).not.toHaveBeenCalled()
})

test('session verification stays fresh for five minutes and does not refetch on focus', () => {
  expect(authSessionQueryOptions).toMatchObject({ staleTime: 300_000, refetchOnWindowFocus: false })
})

test('a temporarily unavailable verification preserves a known session and allows retry at startup', async () => {
  const unavailable = new APIError('Unavailable', 503)
  expect(authSessionContentKind(session, unavailable)).toBe('authenticated')
  expect(authSessionContentKind(session, new APIError('Unauthorized', 401))).toBe('login')
  expect(authSessionContentKind(null, null)).toBe('login')

  const options = {
    ...authSessionQueryOptions,
    queryKey: key,
    retry: false,
    queryFn: vi.fn<() => Promise<AuthSession>>().mockRejectedValueOnce(unavailable).mockResolvedValueOnce(session),
  }
  const content = () => {
    const state = client.getQueryState<AuthSession>(key)
    return authSessionContentKind(state?.data, state?.error)
  }
  await expect(client.fetchQuery(options)).rejects.toBe(unavailable)
  expect(content()).toBe('unavailable')
  await expect(client.fetchQuery(options)).resolves.toEqual(session)
  expect(content()).toBe('authenticated')
  expect(client.getQueryState(key)?.error).toBeNull()
})

test('a new login supersedes an unfinished session read', async () => {
  const delayed = Promise.withResolvers<AuthSession>()
  let signal: AbortSignal | undefined
  const read = client.fetchQuery({
    queryKey: key,
    queryFn: (ctx) => {
      signal = ctx.signal
      return delayed.promise
    },
  })
  storeLocalAuthSession(client, session)
  expect(signal?.aborted).toBe(true)
  delayed.resolve({ ...session, csrf_token: 'stale' })
  await read
  expect(client.getQueryData(key)).toEqual(session)
})

test('stopping renewal aborts and awaits outstanding work and cannot revive a previous login', async () => {
  const delayed = Promise.withResolvers<AuthSession>()
  let signal: AbortSignal | undefined
  const publish = vi.fn()
  const renewal = createAuthSessionRenewal({
    getSession: () => session,
    refresh: async (s) => {
      signal = s
      return delayed.promise
    },
    onRefreshed: publish,
  })
  renewal.activate()
  void renewal.attemptRefresh()
  const stopped = renewal.stop()
  expect(signal?.aborted).toBe(true)
  delayed.resolve(session)
  await stopped
  expect(publish).not.toHaveBeenCalled()
  renewal.deactivate()
  renewal.resume()
  expect(renewal.attemptRefresh()).toBeUndefined()
})

test('only renews after the deadline, coalesces concurrent attempts and delays retry', async () => {
  let now = Date.parse(session.refresh_after) - 1
  const refresh = vi.fn().mockRejectedValueOnce(new Error('offline')).mockResolvedValue(session)
  const renewal = createAuthSessionRenewal({ getSession: () => session, refresh, onRefreshed: vi.fn(), now: () => now })
  renewal.activate()
  expect(renewal.attemptRefresh()).toBeUndefined()
  now++
  await Promise.all([renewal.attemptRefresh(), renewal.attemptRefresh()])
  now += 29_999
  await renewal.attemptRefresh()
  expect(refresh).toHaveBeenCalledTimes(1)
  now++
  await renewal.attemptRefresh()
  expect(refresh).toHaveBeenCalledTimes(2)
})

test('failed sign-out keeps the active session and resumes renewal', async () => {
  client.setQueryData(key, session)
  vi.spyOn(api, 'logout').mockRejectedValue(new Error('offline'))
  const renewed = { ...session, csrf_token: 'renewed' }
  const renewal = createAuthSessionRenewal({
    getSession: () => session,
    refresh: async () => renewed,
    onRefreshed: (next) => client.setQueryData(key, next),
  })
  renewal.activate()
  await expect(logoutLocalAuthSession(client, renewal)).rejects.toThrow('offline')
  expect(client.getQueryData(key)).toEqual(session)
  await renewal.attemptRefresh()
  expect(client.getQueryData(key)).toEqual(renewed)
})

test('a replacement login supersedes sign-out while renewal is stopping', async () => {
  const stopped = Promise.withResolvers<void>()
  const renewal = { stop: () => stopped.promise, resume: vi.fn() }
  const logout = vi.spyOn(api, 'logout').mockResolvedValue()
  const pending = logoutLocalAuthSession(client, renewal)
  clearLocalAuthSession(client)
  setAdminCSRFToken(session.csrf_token)
  storeLocalAuthSession(client, session)
  stopped.resolve()
  await pending
  expect(logout).not.toHaveBeenCalled()
  expect(renewal.resume).not.toHaveBeenCalled()
  expect(client.getQueryData(key)).toEqual(session)
})
