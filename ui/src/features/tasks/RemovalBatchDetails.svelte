<script lang="ts" module>
  const attentionLabels: Record<string, string> = {
    identity_mismatch: 'Storage account changed',
    payer_underfunded: 'Add funds or increase the spending allowance',
    provider_unreachable: 'Provider could not accept removal',
    confirmation_timeout: 'Removal confirmation delayed',
    transaction_reverted: 'Removal transaction failed',
    removal_stalled: 'Provider has not removed the pieces',
    cleanup_stalled: 'Data set cleanup delayed',
  }

  const statusLabels: Record<string, string> = {
    collecting: 'Collecting removals',
    ready: 'Ready to submit',
    submitted: 'Waiting for confirmation',
    queued: 'Waiting for removal',
    settled: 'Removed',
    abandoned: 'Batch released',
  }

  export function removalAttentionLabel(code: string) {
    return attentionLabels[code] ?? 'Removal needs review'
  }
</script>

<script lang="ts">
  import type { TaskRemovalBatch } from '@/api/client'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import ProviderIdentityCell from '$lib/components/app/ProviderIdentityCell.svelte'
  import BatchField from './BatchField.svelte'

  let { batch }: { batch: TaskRemovalBatch } = $props()
</script>

<dl class="flex flex-col gap-2">
  <BatchField label="Status">{statusLabels[batch.status] ?? 'Unknown'}</BatchField>
  {#if batch.attention_code}
    <BatchField label="Attention">{removalAttentionLabel(batch.attention_code)}</BatchField>
  {/if}
  <BatchField label="Provider">
    <ProviderIdentityCell providerID={batch.provider_id} identity={batch.provider_identity} />
  </BatchField>
  {#if batch.data_set_id}
    <BatchField label="Data set" value={batch.data_set_id} />
  {/if}
  <BatchField label="Pieces">{batch.piece_count}</BatchField>
  {#if batch.tx_hash}
    <BatchField label="Transaction">
      <CopyableValue label="Removal transaction" value={batch.tx_hash} monospace maxLength={48} />
    </BatchField>
  {/if}
  {#if batch.last_error}
    <BatchField label="Details">
      <CopyableValue label="Removal error" value={batch.last_error} maxLength={80} />
    </BatchField>
  {/if}
</dl>
