<script lang="ts">
  import { RefreshCwIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import type { ObservabilityProviderObservation } from '@/api/client'
  import { providerLocationLabel } from '@/lib/provider-display'
  import { providerUploadSampleSize, providerUploadSpeedLabel } from '@/lib/provider-upload-speed'
  import { timeAgo } from '@/lib/utils'
  import { mutations } from '@/queries'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import DetailField from '$lib/components/app/DetailField.svelte'
  import DetailGrid from '$lib/components/app/DetailGrid.svelte'
  import DetailNote from '$lib/components/app/DetailNote.svelte'
  import DetailSection from '$lib/components/app/DetailSection.svelte'
  import ProviderUploadSpeedHistory from '$lib/components/app/ProviderUploadSpeedHistory.svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'
  import * as Tooltip from '$lib/components/ui/tooltip/index.js'
  import { checkedLabel } from './view'

  let { provider }: { provider: ObservabilityProviderObservation } = $props()
  const { facts, provider_profile: profile, upload_speed_test: test } = $derived(provider)
  const registry = $derived(
    [
      facts.active === undefined ? undefined : facts.active ? 'Active' : 'Inactive',
      facts.has_pdp === undefined ? undefined : facts.has_pdp ? 'Offers PDP' : 'No PDP offering',
    ]
      .filter(Boolean)
      .join(' · ')
  )
  const healthLabels: Record<string, string> = {
    reachable: 'Reachable',
    unreachable: 'Unreachable',
    'n/a': 'No service URL',
  }
  const tiers = $derived([
    { label: 'Approved', listed: profile?.approved, checkedAt: profile?.approved_checked_at },
    { label: 'Endorsed', listed: profile?.endorsed, checkedAt: profile?.endorsed_checked_at },
  ])
  const refresh = mutations.refreshProviderTiers()
  const failedLists = $derived(
    [
      refresh.data?.approved_result.success === false && 'approved',
      refresh.data?.endorsed_result.success === false && 'endorsed',
    ].filter(Boolean)
  )
</script>

<DetailSection title="Overview">
  <DetailGrid class="@xl:grid-cols-2">
    <DetailField label="Upload speed">
      {providerUploadSpeedLabel(test)}
      {#if test?.tested_at}
        <DetailNote>Tested {timeAgo(test.tested_at)} with {providerUploadSampleSize(test)}</DetailNote>
      {/if}
      <ProviderUploadSpeedHistory {test} />
    </DetailField>
    <DetailField label="Declared location">
      {providerLocationLabel(profile?.registry_snapshot?.pdp_offering?.location) ?? '—'}
    </DetailField>
    <DetailField label="Registry status">{registry || '—'}</DetailField>
    <DetailField label="Health check">
      {healthLabels[facts.health_status ?? ''] ?? '—'}
      <DetailNote>{checkedLabel(provider.signal)}</DetailNote>
    </DetailField>
    <DetailField label="FWSS" wide>
      {#snippet action()}
        <Tooltip.Root>
          <Tooltip.Trigger onclick={() => refresh.mutate()}>
            {#snippet child({ props })}
              <Button
                {...props}
                variant="ghost"
                size="icon-xs"
                aria-label="Refresh FWSS lists for all providers"
                disabled={refresh.isPending}
              >
                {#if refresh.isPending}
                  <Spinner aria-hidden="true" />
                {:else}
                  <HugeiconsIcon icon={RefreshCwIcon} aria-hidden="true" />
                {/if}
              </Button>
            {/snippet}
          </Tooltip.Trigger>
          <Tooltip.Content role="tooltip">Refresh FWSS lists for all providers</Tooltip.Content>
        </Tooltip.Root>
      {/snippet}
      <div class="grid grid-cols-1 gap-x-6 gap-y-3 @sm:grid-cols-2">
        {#each tiers as tier (tier.label)}
          <div>
            {tier.label}: {tier.checkedAt ? (tier.listed ? 'Yes' : 'No') : 'Unknown'}
            {#if tier.checkedAt}
              <DetailNote>Checked {timeAgo(tier.checkedAt)}</DetailNote>
            {/if}
          </div>
        {/each}
      </div>
      {#if refresh.isError}
        <DetailNote class="text-destructive">Could not refresh FWSS lists</DetailNote>
      {:else if failedLists.length}
        <DetailNote class="text-destructive">Could not refresh the FWSS {failedLists.join(' and ')} list</DetailNote>
      {:else if refresh.isSuccess}
        <DetailNote>FWSS lists updated</DetailNote>
      {/if}
    </DetailField>
    <DetailField label="Service URL" wide>
      {#if facts.service_url}
        <CopyableValue
          label="Service URL"
          value={facts.service_url}
          linkHref={facts.service_url}
          external
          monospace
          maxLength={72}
        />
      {:else}
        —
      {/if}
    </DetailField>
  </DetailGrid>
</DetailSection>
