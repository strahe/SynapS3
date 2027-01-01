<script lang="ts">
  import { RefreshCwIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import type { ObservabilityProviderObservation } from '@/api/client'
  import RetryButton from '@/features/tasks/RetryButton.svelte'
  import { timeAgo } from '@/lib/utils'
  import { mutations } from '@/queries'
  import ProviderUploadSpeedButton from '$lib/components/app/ProviderUploadSpeedButton.svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'

  let {
    providerID,
    provider,
    name,
    starting,
    onTest,
  }: {
    providerID: string
    provider?: ObservabilityProviderObservation
    name: string
    starting: boolean
    onTest: () => Promise<string | undefined>
  } = $props()

  const refresh = mutations.refreshProvider()
  const result = $derived(refresh.data)
  let testError = $state<string>()

  async function startTest() {
    testError = undefined
    testError = await onTest()
  }
</script>

<div class="flex flex-col gap-2">
  <div class="flex flex-wrap items-start gap-2">
    {#if provider?.upload_speed_test?.retryable}
      <RetryButton taskID={provider.upload_speed_test.retry_task_id} />
    {:else}
      <ProviderUploadSpeedButton {provider} {name} {starting} onTest={startTest} />
    {/if}
    <Button size="sm" variant="outline" disabled={refresh.isPending} onclick={() => refresh.mutate(providerID)}>
      {#if refresh.isPending}
        <Spinner data-icon="inline-start" aria-hidden="true" />
      {:else}
        <HugeiconsIcon icon={RefreshCwIcon} data-icon="inline-start" aria-hidden="true" />
      {/if}
      Check now
    </Button>
  </div>
  {#if provider?.upload_speed_test?.retry_unavailable_reason}
    <p class="text-xs text-muted-foreground">{provider.upload_speed_test.retry_unavailable_reason}</p>
  {/if}
  {#if testError}
    <p role="alert" class="text-xs text-destructive">{testError}</p>
  {/if}
  {#if refresh.isError}
    <p role="alert" class="text-xs text-destructive">Could not check this provider.</p>
  {:else if result && !result.profile_result.success}
    <p role="alert" class="text-xs text-destructive">
      Registry refresh failed {timeAgo(result.profile_result.attempted_at)}. The previous details remain available.
    </p>
  {:else if result && !result.health_result.success}
    <p role="alert" class="text-xs text-destructive">
      Health check failed {timeAgo(result.health_result.attempted_at)}. The previous result remains visible.
    </p>
  {/if}
</div>
