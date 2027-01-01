<script lang="ts">
  import { InformationCircleIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import type { ProviderReplacement, ProviderReplacementTermination, StorageDataSetSummary } from '@/api/client'
  import RetryButton from '@/features/tasks/RetryButton.svelte'
  import {
    activeReplacements,
    replacementNextStep,
    replacementStatusLabel,
    replacementStatusTone,
  } from '@/lib/provider-replacement'
  import { replicaLabel } from '@/lib/storage-status-labels'
  import DetailTextDialog from '$lib/components/app/DetailTextDialog.svelte'
  import DisclosureSection from '$lib/components/app/DisclosureSection.svelte'
  import ProviderIdentityCell from '$lib/components/app/ProviderIdentityCell.svelte'
  import ProviderReplacementProgress from '$lib/components/app/ProviderReplacementProgress.svelte'
  import RelativeTime from '$lib/components/app/RelativeTime.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import TransactionHashes from '$lib/components/app/TransactionHashes.svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Card from '$lib/components/ui/card/index.js'

  let { replacements, dataSets }: { replacements: ProviderReplacement[]; dataSets: StorageDataSetSummary[] } = $props()

  const active = $derived(activeReplacements(replacements))
  let lastError = $state<string | null>(null)
</script>

{#snippet termination(title: string, data: ProviderReplacementTermination | null)}
  {#if data && (data.tx_hash || data.confirmed_tx_hash || data.epoch !== null || data.attempts.length)}
    <DisclosureSection {title}>
      <div class="flex min-w-0 flex-col gap-3">
        {#each data.attempts as attempt (attempt.id)}
          <div class="flex min-w-0 flex-col gap-2">
            <div class="flex flex-wrap items-center gap-2 text-xs">
              Transaction {attempt.attempt_no}
              {#if attempt.receipt_status === 0}
                <StatusBadge tone="danger">Failed</StatusBadge>
              {:else if attempt.receipt_status === 1}
                <StatusBadge tone="success">Succeeded</StatusBadge>
              {:else}
                <StatusBadge tone="neutral">{attempt.unsent_at ? 'Not sent' : 'Outcome unknown'}</StatusBadge>
              {/if}
              {#if attempt.attempted_at}
                <RelativeTime value={attempt.attempted_at} />
              {/if}
            </div>
            <TransactionHashes txHash={attempt.tx_hash} confirmedTxHash={attempt.confirmed_tx_hash} />
          </div>
        {:else}
          <TransactionHashes txHash={data.tx_hash} confirmedTxHash={data.confirmed_tx_hash} />
        {/each}
        {#if data.epoch !== null}
          <p class="text-muted-foreground">End epoch {data.epoch}</p>
        {/if}
      </div>
    </DisclosureSection>
  {/if}
{/snippet}

{#if active.length}
  <Card.Root size="sm">
    <Card.Header><Card.Title>Provider replacements</Card.Title></Card.Header>
    <Card.Content class="flex min-w-0 flex-col gap-3">
      {#each active as replacement (replacement.id)}
        {const sourceReplaceable = $derived(
          dataSets.some((row) => row.id === replacement.source.id && row.replaceable)
        )}
        {const nextStep = $derived(replacementNextStep(replacement, sourceReplaceable))}
        {const retiring = $derived(replacement.status === 'superseded' ? replacement.target : replacement.source)}
        <div class="flex min-w-0 flex-col gap-2 rounded-md border p-3">
          <div class="flex flex-wrap items-center gap-2">
            {#if replacement.retirement_attention}
              <span class="font-medium">Retiring storage for {replicaLabel(replacement.copy_index)} ·</span>
              <ProviderIdentityCell providerID={retiring.provider_id} identity={retiring.provider_identity} />
              <StatusBadge tone="danger">Retirement stopped</StatusBadge>
            {:else}
              <span class="font-medium">Replacing {replicaLabel(replacement.copy_index)} ·</span>
              <ProviderIdentityCell
                providerID={replacement.source.provider_id}
                identity={replacement.source.provider_identity}
              />
              <span>→</span>
              <ProviderIdentityCell
                providerID={replacement.target.provider_id}
                identity={replacement.target.provider_identity}
              />
              <StatusBadge tone={replacementStatusTone(replacement.status)}>
                {replacementStatusLabel(replacement.status)}
              </StatusBadge>
            {/if}
          </div>
          <ProviderReplacementProgress progress={replacement.progress} />
          {@render termination('Source termination', replacement.source.termination)}
          {@render termination('Target termination', replacement.target.termination)}
          {#if nextStep}
            <p class="text-muted-foreground">{nextStep}</p>
          {/if}
          {#if replacement.last_error}
            <Button variant="outline" size="sm" class="w-fit" onclick={() => (lastError = replacement.last_error)}>
              <HugeiconsIcon icon={InformationCircleIcon} data-icon="inline-start" aria-hidden="true" />
              Error details
            </Button>
          {/if}
          {#if replacement.retryable}
            <div><RetryButton taskID={replacement.retry_task_id} warning={replacement.retry_warning} /></div>
          {:else if replacement.retry_unavailable_reason}
            <p class="text-muted-foreground">{replacement.retry_unavailable_reason}</p>
          {/if}
        </div>
      {/each}
    </Card.Content>
  </Card.Root>
{/if}
<DetailTextDialog title="Provider replacement diagnostics" text={lastError} onClose={() => (lastError = null)} />
