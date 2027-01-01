<script lang="ts">
  import { createQuery, useQueryClient } from '@tanstack/svelte-query'
  import { onMount } from 'svelte'
  import { type AuthSession, addAuthInvalidationListener } from '@/api/client'
  import type { ThemePreference } from '@/lib/theme'
  import PageError from '$lib/components/app/PageError.svelte'
  import { Spinner } from '$lib/components/ui/spinner/index.js'
  import {
    authSessionContentKind,
    authSessionQueryOptions,
    clearLocalAuthSession,
    storeLocalAuthSession,
    verifyLocalAuthSession,
  } from './auth-session'
  import Login from './Login.svelte'

  let {
    dark,
    preference,
    changeTheme,
  }: {
    dark: boolean
    preference: ThemePreference
    changeTheme: (theme: ThemePreference) => void
  } = $props()
  const client = useQueryClient()
  const session = createQuery(() => ({
    queryKey: ['authSession'],
    queryFn: ({ signal }): Promise<AuthSession | null> => verifyLocalAuthSession(client, signal),
    retry: false,
    ...authSessionQueryOptions,
  }))
  const content = $derived(authSessionContentKind(session.data, session.error))
  onMount(() => addAuthInvalidationListener(() => clearLocalAuthSession(client)))

  const channel = typeof BroadcastChannel === 'function' ? new BroadcastChannel('synaps3-admin-session') : undefined
  onMount(() => {
    if (!channel) return
    channel.onmessage = ({ data }) => {
      if (data !== 'login' && data !== 'logout') return
      clearLocalAuthSession(client)
      if (data === 'login') void client.resetQueries({ queryKey: ['authSession'] })
    }
    return () => channel.close()
  })

  function signedIn(data: AuthSession) {
    storeLocalAuthSession(client, data)
    channel?.postMessage('login')
  }
</script>

{#if content === 'authenticated' && session.data}
  {#await import('./Dashboard.svelte')}
    <main class="flex min-h-svh items-center justify-center"><Spinner /></main>
  {:then dashboard}
    {#key session.data.csrf_token}
      <dashboard.default
        session={session.data}
        {channel}
        verificationUnavailable={session.isError}
        retryVerification={() => void session.refetch()}
        verifying={session.isFetching}
        {dark}
        {preference}
        {changeTheme}
      />
    {/key}
  {:catch}
    <PageError title="Could not load the dashboard." onRetry={() => location.reload()} class="m-6" />
  {/await}
{:else}
  <main class="flex min-h-svh items-center justify-center p-6">
    {#if content === 'loading'}
      <Spinner class="size-5" />
    {:else if content === 'unavailable'}
      <PageError
        title="Could not verify your session."
        onRetry={() => void session.refetch()}
        retrying={session.isFetching}
        class="max-w-sm"
      />
    {:else}
      <Login onAuthenticated={signedIn} />
    {/if}
  </main>
{/if}
