<script lang="ts">
  import { QueryClient, QueryClientProvider } from '@tanstack/svelte-query'
  import { onMount } from 'svelte'
  import { APIError } from '@/api/client'
  import {
    getSystemThemeMediaQuery,
    readThemePreference,
    resolveThemeDark,
    type ThemePreference,
    writeThemePreference,
  } from '@/lib/theme'
  import { listenForNavigation } from './app/router.svelte'
  import Session from './app/Session.svelte'

  const client = new QueryClient({
    defaultOptions: {
      queries: {
        staleTime: 5000,
        retry: (count, error) =>
          count === 0 && error.name !== 'AbortError' && !(error instanceof APIError && error.status === 401),
      },
      mutations: { retry: false },
    },
  })
  const media = getSystemThemeMediaQuery()
  let preference = $state(readThemePreference())
  let prefersDark = $state(media?.matches ?? false)
  const dark = $derived(resolveThemeDark(preference, prefersDark))

  function changeTheme(value: ThemePreference) {
    preference = value
    writeThemePreference(value)
  }

  $effect(() => {
    document.documentElement.classList.toggle('dark', dark)
  })

  onMount(listenForNavigation)
  onMount(() => {
    const update = (e: MediaQueryListEvent) => {
      prefersDark = e.matches
    }
    media?.addEventListener('change', update)
    return () => media?.removeEventListener('change', update)
  })
</script>

<QueryClientProvider {client}>
  <Session {dark} {preference} {changeTheme} />
</QueryClientProvider>
