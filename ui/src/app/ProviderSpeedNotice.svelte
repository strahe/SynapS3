<script lang="ts">
  import { NotificationOff01Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { createQuery } from '@tanstack/svelte-query'
  import { providerSpeedNoticeState } from '@/lib/upload-speed-setup'
  import { mutations, queries } from '@/queries'
  import Banner from '$lib/components/app/Banner.svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'
  import { href } from './router.svelte'

  const key = 'synaps3.provider-speed-notice.dismissed'
  const summary = createQuery(() => queries.uploadSpeedSummary())
  const startTests = mutations.startAllUploadSpeedTests()
  let dismissed = $state(readPreference())
  const notice = $derived(providerSpeedNoticeState({ enabled: true, summary: summary.data, dismissed }))

  function readPreference() {
    try {
      return localStorage.getItem(key) === 'true'
    } catch {
      return false
    }
  }

  function dismiss() {
    dismissed = true
    try {
      localStorage.setItem(key, 'true')
    } catch {
      return
    }
  }
</script>

{#if summary.isError && !summary.data}
  <div class="shrink-0 px-6 pt-6">
    <Banner tone="warning" title="Could not check provider speeds">
      <Button variant="outline" size="sm" onclick={() => summary.refetch()} disabled={summary.isFetching}>Retry</Button>
    </Banner>
  </div>
{:else if notice.kind !== 'hidden'}
  <div class="shrink-0 px-6 pt-6">
    <Banner tone={notice.tone} title={notice.title}>
      <div class="flex w-full flex-wrap items-center justify-between gap-3">
        <span class="min-w-0 flex-1 wrap-anywhere">{notice.message}</span>
        <div class="flex flex-wrap gap-2">
          {#if summary.data?.can_test_remaining}
            <Button variant="outline" size="sm" onclick={() => startTests.mutate()} disabled={startTests.isPending}>
              {#if startTests.isPending}
                <Spinner data-icon="inline-start" />
              {/if}
              Test remaining providers
            </Button>
          {/if}
          <Button variant="outline" size="sm" href={href('/storage-topology', { tab: 'providers' })}>Storage</Button>
          {#if notice.dismissible}
            <Button variant="outline" size="sm" onclick={dismiss}>
              <HugeiconsIcon icon={NotificationOff01Icon} data-icon="inline-start" aria-hidden="true" /> Dismiss
            </Button>
          {/if}
        </div>
      </div>
      {#if startTests.isError}
        <p role="alert">Could not start provider tests. Try again.</p>
      {/if}
    </Banner>
  </div>
{/if}
