<script lang="ts">
  import PageError from '$lib/components/app/PageError.svelte'
  import PageLoading from '$lib/components/app/PageLoading.svelte'
  import { pageLoader } from './pages'
  import { route } from './router.svelte'

  const load = $derived(pageLoader(route.pathname, route.bucket))
  const current = $derived(load?.())
</script>

{#if current}
  {#await current}
    <PageLoading class="p-6" />
  {:then page}
    {#key route.bucket}
      <page.default />
    {/key}
  {:catch}
    <PageError title="Could not load the page." onRetry={() => location.reload()} class="m-6" />
  {/await}
{:else}
  <div class="p-6">
    <h1 class="text-lg font-semibold">Page not found</h1>
    <a href="/" class="underline">Open overview</a>
  </div>
{/if}
