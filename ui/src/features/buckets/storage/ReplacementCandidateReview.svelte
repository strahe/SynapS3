<script lang="ts">
  import type { ReplacementProviderCandidate } from '@/api/client'
  import { createProviderSpeedTest } from '@/features/storage/upload-speed'
  import RetryButton from '@/features/tasks/RetryButton.svelte'
  import {
    providerCandidateDisabledReason,
    providerCandidateLabel,
    providerCandidateRefusalWarning,
  } from '@/lib/provider-replacement'
  import { providerUploadSpeedLabel, providerUploadSpeedTestErrorMessage } from '@/lib/provider-upload-speed'
  import { mutations } from '@/queries'
  import Banner from '$lib/components/app/Banner.svelte'
  import ProviderProfileDetails from '$lib/components/app/ProviderProfileDetails.svelte'
  import ProviderUploadSpeedButton from '$lib/components/app/ProviderUploadSpeedButton.svelte'
  import ProviderUploadSpeedHistory from '$lib/components/app/ProviderUploadSpeedHistory.svelte'
  import RelativeTime from '$lib/components/app/RelativeTime.svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Card from '$lib/components/ui/card/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'

  let {
    provider,
    supportedTokenAddress,
    selected,
    pending,
    onSelect,
  }: {
    provider: ReplacementProviderCandidate
    supportedTokenAddress?: string
    selected: boolean
    pending: boolean
    onSelect: () => void
  } = $props()

  const refresh = mutations.refreshProvider()
  const speedTest = createProviderSpeedTest()
  const providerID = $derived(provider.provider_id)
  const label = $derived(providerCandidateLabel(provider))
  const warning = $derived(providerCandidateRefusalWarning(provider))
  const signal = $derived(provider.observation?.signal)
  const test = $derived(provider.upload_speed_test)
  const result = $derived(refresh.data?.provider_id === providerID ? refresh.data : null)

  function testUploadSpeed() {
    const id = providerID
    void speedTest.start(id, label, () => providerID === id && speedTest.request.variables === id)
  }
</script>

<Card.Root size="sm">
  <Card.Header>
    <Card.Title class="min-w-0 wrap-anywhere">{label}</Card.Title>
    <Card.Description>{selected ? 'Selected for replacement' : 'Review before selecting'}</Card.Description>
    {#if !selected}
      <Card.Action>
        <Button size="sm" disabled={!provider.manual_selectable || pending} onclick={onSelect}>
          Select this provider
        </Button>
      </Card.Action>
    {/if}
  </Card.Header>
  <Card.Content class="flex min-w-0 flex-col gap-3">
    {#if !provider.manual_selectable}
      <p class="text-muted-foreground">{providerCandidateDisabledReason(provider)}</p>
    {:else if warning}
      <Banner tone="warning">{warning}</Banner>
    {/if}
    <ProviderProfileDetails profile={provider.provider_profile} {supportedTokenAddress} />
    <p class="text-muted-foreground">
      Health: {signal?.status ?? 'Not checked'} ·
      {#if signal?.freshness.last_checked_at}
        <RelativeTime value={signal.freshness.last_checked_at} />
      {:else}
        No recent result
      {/if}
    </p>
    <p class="text-muted-foreground">Upload speed: {providerUploadSpeedLabel(test)}</p>
    <ProviderUploadSpeedHistory {test} />
  </Card.Content>
  <Card.Footer class="flex flex-col items-start gap-2">
    <div class="flex flex-wrap gap-2">
      <Button size="sm" variant="outline" disabled={refresh.isPending} onclick={() => refresh.mutate(providerID)}>
        {#if refresh.isPending}
          <Spinner data-icon="inline-start" aria-hidden="true" />
        {/if}
        Check now
      </Button>
      {#if test?.retryable}
        <RetryButton taskID={test.retry_task_id} />
      {:else}
        <ProviderUploadSpeedButton
          {provider}
          name={label}
          starting={speedTest.isTesting(providerID)}
          onTest={testUploadSpeed}
        />
      {/if}
    </div>
    {#if test?.retry_unavailable_reason}
      <p class="text-muted-foreground">{test.retry_unavailable_reason}</p>
    {/if}
    {#if refresh.isError && refresh.variables === providerID}
      <p class="text-destructive">Could not check this provider. Try again.</p>
    {:else if result && !result.profile_result.success}
      <p class="text-destructive">
        Registry refresh failed <RelativeTime value={result.profile_result.attempted_at} />. The previous details remain
        available.
      </p>
    {:else if result && !result.health_result.success}
      <p class="text-destructive">
        Health check failed <RelativeTime value={result.health_result.attempted_at} />. The previous result remains
        visible.
      </p>
    {/if}
    {#if speedTest.request.variables === providerID}
      {#if speedTest.request.isSuccess && !test}
        <p class="text-muted-foreground">Upload speed test started.</p>
      {:else if speedTest.request.isError}
        <p class="text-destructive">{providerUploadSpeedTestErrorMessage(speedTest.request.error, label)}</p>
      {/if}
    {/if}
  </Card.Footer>
</Card.Root>
