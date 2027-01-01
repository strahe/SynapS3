<script lang="ts">
  import { ArrowRight01Icon, DatabaseIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import type { ObservabilityProviderObservation, ObservabilitySignal } from '@/api/client'
  import { activePiecesValue } from '@/lib/data-set-storage-health'
  import { providerDisplayName, providerLocationLabel, providerRegistryLabel } from '@/lib/provider-display'
  import { replicaLabel } from '@/lib/storage-status-labels'
  import {
    bucketIssueTone,
    countLabel,
    dataSetDisplayLabel,
    freshnessLabel,
    localStatusLabel,
    localStatusTone,
    observabilityStatusTone,
    type StorageTopologyDetailTarget,
  } from '@/lib/storage-topology'
  import { cn } from '@/lib/utils'
  import Banner from '$lib/components/app/Banner.svelte'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import DetailBody from '$lib/components/app/DetailBody.svelte'
  import DetailField from '$lib/components/app/DetailField.svelte'
  import DetailGrid from '$lib/components/app/DetailGrid.svelte'
  import DetailHeader from '$lib/components/app/DetailHeader.svelte'
  import DetailSection from '$lib/components/app/DetailSection.svelte'
  import DisclosureSection from '$lib/components/app/DisclosureSection.svelte'
  import ProviderProfileDetails from '$lib/components/app/ProviderProfileDetails.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Sheet from '$lib/components/ui/sheet/index.js'
  import ProviderActions from './ProviderActions.svelte'
  import ProviderOverview from './ProviderOverview.svelte'
  import SignalBadge from './SignalBadge.svelte'
  import StorageConfirmationsBadge from './StorageConfirmationsBadge.svelte'
  import { checkedLabel, signalReasons, targetKey } from './view'

  let {
    target,
    starting,
    testUploadSpeed,
    providersByID,
    confirmations,
    onClose,
    toProvider,
    toDataSet,
  }: {
    target: StorageTopologyDetailTarget | null
    starting: boolean
    testUploadSpeed: (id: string, name: string) => Promise<string | undefined>
    providersByID: Map<string, ObservabilityProviderObservation>
    confirmations: Record<string, number>
    onClose: () => void
    toProvider: (id: string) => void
    toDataSet: (id: number) => void
  } = $props()

  let titleRef = $state.raw<HTMLElement | null>(null)
  let closing = $state.raw<StorageTopologyDetailTarget | null>(null)
  const shown = $derived(target ?? closing)
  const fallback = {
    available: 'Available',
    degraded: 'Degraded',
    unavailable: 'Unavailable',
    unknown: 'Health is unknown',
  }

  $effect(() => {
    titleRef?.focus({ preventScroll: true })
  })

  function changeOpen(open: boolean) {
    if (open) return
    closing = target
    onClose()
  }
</script>

{#snippet health(signal: ObservabilitySignal)}
  {const details = $derived(signalReasons(signal))}
  {const tone = $derived(observabilityStatusTone(signal.status))}
  {#if signal.status !== 'available' || details.length}
    <Banner
      tone={tone === 'danger' ? 'danger' : tone === 'neutral' ? 'info' : 'warning'}
      title={details[0] ?? fallback[signal.status]}
    >
      {#each details.slice(1) as detail (detail)}
        <div>{detail}</div>
      {/each}
      {#if signal.last_error}
        <CopyableValue label="Last error" value={signal.last_error} maxLength={72} />
      {/if}
      <div>{checkedLabel(signal)}</div>
    </Banner>
  {/if}
{/snippet}

{#snippet related(title: string, subtitle: string, signal: ObservabilitySignal | undefined, onClick: () => void)}
  {const problem = $derived(signal && signal.status !== 'available' && signalReasons(signal)[0])}
  <button
    type="button"
    onclick={onClick}
    class="flex w-full min-w-0 items-center gap-3 rounded-md border px-3 py-2 text-left transition-colors hover:bg-muted/50 focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
  >
    <span class="flex min-w-0 flex-1 flex-col">
      <span class="truncate text-sm font-medium">{title}</span>
      {#if subtitle}
        <span class="truncate text-xs text-muted-foreground">{subtitle}</span>
      {/if}
      {#if problem}
        <span
          class={cn(
            'truncate text-xs text-muted-foreground',
            signal?.status === 'unavailable' && 'text-status-danger',
            signal?.status === 'degraded' && 'text-status-warning'
          )}
        >
          {problem}
        </span>
      {/if}
    </span>
    <SignalBadge status={signal?.status ?? 'unknown'} {signal} />
    <HugeiconsIcon icon={ArrowRight01Icon} class="size-4 shrink-0 text-muted-foreground" aria-hidden="true" />
  </button>
{/snippet}

{#snippet openBucket(name: string)}
  <Button href={`/buckets/${encodeURIComponent(name)}`} variant="outline" size="sm">
    <HugeiconsIcon icon={DatabaseIcon} data-icon="inline-start" aria-hidden="true" /> Open bucket
  </Button>
{/snippet}

{#snippet identifiers(values: [string, string | undefined][])}
  <DisclosureSection title="Identifiers">
    <dl class="grid grid-cols-1 gap-x-6 gap-y-3 text-sm @sm:grid-cols-2">
      {#each values as [label, value] (label)}
        <DetailField {label}>
          {#if value}
            <CopyableValue {label} {value} monospace maxLength={28} />
          {:else}
            —
          {/if}
        </DetailField>
      {/each}
    </dl>
  </DisclosureSection>
{/snippet}

<Sheet.Root
  open={target !== null}
  onOpenChange={changeOpen}
  onOpenChangeComplete={(open) => {
    if (!open) closing = null
  }}
>
  <Sheet.Content
    side="right"
    class="gap-0 data-[side=right]:w-[min(720px,calc(100vw-2rem))] data-[side=right]:sm:max-w-[720px]"
    onOpenAutoFocus={(event) => {
      event.preventDefault()
      titleRef?.focus({ preventScroll: true })
    }}
  >
    {#if shown}
      {#key targetKey(shown)}
        {#if shown.kind === 'provider'}
          {const { provider, providerID, dataSets } = $derived(shown)}
          {const profile = $derived(provider?.provider_profile)}
          {const name = $derived(providerDisplayName(providerID, profile?.name))}
          {const registry = $derived(providerRegistryLabel(providerID))}
          {const location = $derived(providerLocationLabel(profile?.registry_snapshot?.pdp_offering?.location))}
          <DetailHeader
            bind:titleRef
            kind="Provider"
            title={name}
            subtitle={[name === registry ? undefined : registry, location].filter(Boolean).join(' · ') || registry}
          >
            {#snippet badge()}
              <SignalBadge status={provider?.signal.status ?? 'unknown'} signal={provider?.signal} />
            {/snippet}
            {#snippet actions()}
              <ProviderActions
                {providerID}
                {provider}
                {name}
                {starting}
                onTest={() => testUploadSpeed(providerID, name)}
              />
            {/snippet}
          </DetailHeader>
          <DetailBody>
            {#if provider}
              {@render health(provider.signal)}
              <ProviderOverview {provider} />
            {:else}
              <Banner tone="info" title="No health check recorded yet">Use Check now to run a health check.</Banner>
            {/if}
            <DetailSection title={`Data sets on this provider (${dataSets.length})`}>
              <div class="flex flex-col gap-2">
                {#each dataSets as item (item.facts.local_data_set_id)}
                  {@render related(
                    `${item.facts.bucket_name} · ${replicaLabel(item.facts.copy_index)}`,
                    dataSetDisplayLabel(item),
                    item.signal,
                    () => toDataSet(item.facts.local_data_set_id)
                  )}
                {:else}
                  <p class="text-sm text-muted-foreground">No data sets use this provider.</p>
                {/each}
              </div>
            </DetailSection>
            <DisclosureSection title="Registry details">
              <ProviderProfileDetails {profile} />
            </DisclosureSection>
          </DetailBody>
        {:else if shown.kind === 'data-set'}
          {const { dataSet, provider } = $derived(shown)}
          {const { facts, signal } = $derived(dataSet)}
          {const name = $derived(providerDisplayName(facts.provider_id, provider?.provider_profile?.name))}
          {const registry = $derived(providerRegistryLabel(facts.provider_id))}
          {const location = $derived(
            providerLocationLabel(provider?.provider_profile?.registry_snapshot?.pdp_offering?.location, {
              compact: true,
            })
          )}
          <DetailHeader
            bind:titleRef
            kind="Data set"
            title={dataSetDisplayLabel(dataSet)}
            subtitle={`${facts.bucket_name} · ${replicaLabel(facts.copy_index)}`}
          >
            {#snippet badge()}
              <SignalBadge status={signal.status} {signal} />
            {/snippet}
            {#snippet actions()}
              {@render openBucket(facts.bucket_name)}
            {/snippet}
          </DetailHeader>
          <DetailBody>
            {@render health(signal)}
            <DetailSection title="Overview">
              <DetailGrid>
                <DetailField label="Bucket">
                  <a href={`/buckets/${encodeURIComponent(facts.bucket_name)}`} class="font-medium hover:underline">
                    {facts.bucket_name}
                  </a>
                </DetailField>
                <DetailField label="Replica">{replicaLabel(facts.copy_index)}</DetailField>
                <DetailField label="Local status">
                  <div class="flex flex-wrap items-center gap-2">
                    <StatusBadge tone={localStatusTone(facts.local_status)}>
                      {localStatusLabel(facts.local_status)}
                    </StatusBadge>
                    <StorageConfirmationsBadge count={confirmations[facts.local_data_set_id] ?? 0} />
                  </div>
                </DetailField>
                <DetailField label="Pieces">{activePiecesValue(facts)}</DetailField>
                <DetailField label="Last checked">{freshnessLabel(signal.freshness)}</DetailField>
              </DetailGrid>
            </DetailSection>
            <DetailSection title="Provider">
              {@render related(
                name,
                [name === registry ? undefined : registry, location].filter(Boolean).join(' · '),
                provider?.signal,
                () => toProvider(facts.provider_id)
              )}
            </DetailSection>
            {@render identifiers([
              ['Chain data set ID', facts.chain_data_set_id],
              ['Client data set ID', facts.client_data_set_id],
              ['Local ID', String(facts.local_data_set_id)],
            ])}
          </DetailBody>
        {:else}
          {const { node, dataSets } = $derived(shown)}
          {const name = $derived(node.data.bucketName ?? node.label)}
          {const issues = $derived(node.data.issueCount ?? 0)}
          <DetailHeader
            bind:titleRef
            kind="Bucket"
            title={name}
            subtitle={`${countLabel(node.data.replicaCount ?? 0, 'replica')} · ${countLabel(node.data.providerIDs?.length ?? 0, 'provider')}`}
          >
            {#snippet badge()}
              <StatusBadge tone={bucketIssueTone(issues, node.tone)}>
                {issues > 0 ? countLabel(issues, 'issue') : 'Healthy'}
              </StatusBadge>
            {/snippet}
            {#snippet actions()}
              {@render openBucket(name)}
            {/snippet}
          </DetailHeader>
          <DetailBody>
            <DetailSection title="Replicas">
              <div class="flex flex-col gap-2">
                {#each dataSets as item (item.facts.local_data_set_id)}
                  {const id = $derived(item.facts.provider_id)}
                  {@render related(
                    replicaLabel(item.facts.copy_index),
                    `${dataSetDisplayLabel(item)} · ${providerDisplayName(id, providersByID.get(id)?.provider_profile?.name)}`,
                    item.signal,
                    () => toDataSet(item.facts.local_data_set_id)
                  )}
                {/each}
              </div>
            </DetailSection>
            {#if node.data.bucketID !== undefined}
              {@render identifiers([['Bucket ID', String(node.data.bucketID)]])}
            {/if}
          </DetailBody>
        {/if}
      {/key}
    {/if}
  </Sheet.Content>
</Sheet.Root>
