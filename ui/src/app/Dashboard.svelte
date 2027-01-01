<script lang="ts">
  import { createQuery, useQueryClient } from '@tanstack/svelte-query'
  import { onDestroy, onMount } from 'svelte'
  import { toast } from 'svelte-sonner'
  import { type AuthSession, api } from '@/api/client'
  import { provideUserCredentials } from '@/features/users/credentials.svelte'
  import { createAuthSessionRenewal } from '@/lib/auth-session-renewal'
  import type { ThemePreference } from '@/lib/theme'
  import { queries } from '@/queries'
  import Banner from '$lib/components/app/Banner.svelte'
  import PageError from '$lib/components/app/PageError.svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Sidebar from '$lib/components/ui/sidebar/index.js'
  import { Toaster } from '$lib/components/ui/sonner/index.js'
  import { createPendingLogouts, logoutLocalAuthSession, setPendingLogout } from './auth-session'
  import { subscribeToEvents } from './events'
  import Navigation from './Navigation.svelte'
  import PageOutlet from './PageOutlet.svelte'
  import ProviderSpeedNotice from './ProviderSpeedNotice.svelte'
  import ReadinessBanner from './ReadinessBanner.svelte'
  import { fullRuntimeAvailable, rootContentKind, rootUsesSetupShell } from './root-content'
  import { route } from './router.svelte'

  let {
    session,
    channel,
    verificationUnavailable,
    retryVerification,
    verifying,
    dark,
    preference,
    changeTheme,
  }: {
    session: AuthSession
    channel: BroadcastChannel | undefined
    verificationUnavailable: boolean
    retryVerification: () => void
    verifying: boolean
    dark: boolean
    preference: ThemePreference
    changeTheme: (value: ThemePreference) => void
  } = $props()

  const client = useQueryClient()
  const settings = createQuery(() => queries.settings())
  const ready = $derived(fullRuntimeAvailable(settings.data, settings.isLoading))
  const setup = $derived(settings.isLoading || rootUsesSetupShell(settings.data))
  const requiresSetup = $derived(rootContentKind(settings.data, route.pathname) === 'setup-required')
  const logouts = createPendingLogouts()
  let localLogout = $state<number>()
  const signingOut = $derived(localLogout !== undefined)
  let logoutFailed = $state(false)
  let open = $state(!document.cookie.split('; ').includes('sidebar_state=false'))

  setPendingLogout(logouts.wait)
  provideUserCredentials()
  onDestroy(() => {
    for (const { id } of toast.getActiveToasts()) toast('', { id, description: '', style: 'display: none' })
    toast.dismiss()
  })

  const renewal = createAuthSessionRenewal({
    getSession: () => session,
    refresh: (signal) => api.refreshAuthSession({ signal }),
    onRefreshed: (updated) => client.setQueryData(['authSession'], updated),
  })

  onMount(() => {
    renewal.activate()
    channel?.addEventListener('message', receiveLogout)
    const unsubscribe = client.getQueryCache().subscribe((event) => {
      if (event.type !== 'updated' || event.query.queryKey[0] !== 'authSession') return
      if (event.action.type === 'success' && event.action.data) logouts.finish('verification')
    })
    return () => {
      renewal.deactivate()
      unsubscribe()
      channel?.removeEventListener('message', receiveLogout)
      finishLogout()
      logouts.clear()
    }
  })

  $effect(() => {
    if (ready) return subscribeToEvents(client)
  })

  function activity(event: Event) {
    if (event.isTrusted) void renewal.attemptRefresh()
  }

  function keydown(event: KeyboardEvent) {
    activity(event)
    if (
      event.key.toLowerCase() === 'b' &&
      (event.ctrlKey || event.metaKey) &&
      event.target instanceof Element &&
      event.target.closest('input, textarea, select, [contenteditable="true"], [role="textbox"]')
    )
      event.stopPropagation()
  }

  function receiveLogout({ data }: MessageEvent) {
    if (typeof data?.id !== 'number') return
    if (data.type === 'logout-start') logouts.start(data.id)
    if (data.type === 'logout-end' && logouts.has(data.id)) {
      renewal.cancelPending()
      logouts.start('verification')
      logouts.finish(data.id)
      if (!signingOut) retryVerification()
    }
  }

  function finishLogout() {
    if (localLogout === undefined) return
    channel?.postMessage({ type: 'logout-end', id: localLogout })
    logouts.finish(localLogout)
    localLogout = undefined
  }

  function logout() {
    if (signingOut) return
    logoutFailed = false
    localLogout = Math.random()
    logouts.start(localLogout)
    channel?.postMessage({ type: 'logout-start', id: localLogout })
    void logoutLocalAuthSession(client, renewal, () => {
      channel?.postMessage('logout')
      localLogout = undefined
      logouts.clear()
    })
      .catch(() => {
        logoutFailed = true
        if (logouts.has('verification')) retryVerification()
      })
      .finally(finishLogout)
  }
</script>

<svelte:document onpointerdown={activity} onclick={activity} onkeydown={keydown} onwheel={activity} />
<svelte:window onpagehide={finishLogout} />

<Sidebar.Provider bind:open>
  <Navigation {setup} username={session.username} {preference} {changeTheme} {logout} {signingOut} />
  <Sidebar.Inset class="min-w-0 overflow-auto has-data-[fill-viewport]:h-svh">
    {#if verificationUnavailable}
      <PageError title="Could not verify your session." onRetry={retryVerification} retrying={verifying} />
    {/if}
    {#if logoutFailed}
      <PageError title="Could not sign out." onRetry={logout} retrying={signingOut} />
    {/if}
    <div class="flex h-14 shrink-0 items-center gap-2 border-b px-4 md:hidden">
      <Sidebar.Trigger />
      <span class="font-semibold">SynapS3</span>
    </div>
    {#if requiresSetup}
      <div class="flex flex-1 items-center justify-center p-6">
        <Banner tone="warning" title="Setup required" class="max-w-xl">
          <p>SynapS3 is running in setup mode. Complete configuration in Settings, then restart the service.</p>
          <span class="break-all font-mono text-xs">{settings.data?.config_path}</span>
          <Button href="/settings">Open settings</Button>
        </Banner>
      </div>
    {:else}
      {#if ready}
        <ReadinessBanner />
        <ProviderSpeedNotice />
      {/if}
      <PageOutlet />
    {/if}
  </Sidebar.Inset>
</Sidebar.Provider>

<div class="contents [&_[data-sonner-toast][data-removed=true]]:invisible">
  <Toaster theme={dark ? 'dark' : 'light'} position="bottom-right" />
</div>
