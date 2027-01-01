<script lang="ts">
  import type { TaskStorageConfirmation } from '@/api/client'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import ProviderIdentityCell from '$lib/components/app/ProviderIdentityCell.svelte'
  import BatchField from './BatchField.svelte'

  let { confirmation }: { confirmation: TaskStorageConfirmation } = $props()
</script>

<dl class="flex flex-col gap-2">
  <BatchField label="Provider">
    <ProviderIdentityCell providerID={confirmation.provider_id} identity={confirmation.provider_identity} />
  </BatchField>
  <BatchField label="Data set" value={confirmation.data_set_id} />
  <BatchField label={confirmation.piece_count === 1 ? 'Piece' : 'Pieces'}>
    {#if confirmation.piece_count !== 1}
      <span>{confirmation.piece_count} pieces</span>
    {/if}
    {#if confirmation.piece_cids?.length}
      <ul class="flex max-h-40 flex-col gap-1 overflow-y-auto">
        {#each confirmation.piece_cids as cid (cid)}
          <li class="min-w-0">
            <CopyableValue label="Piece CID" value={cid} monospace maxLength={48} />
          </li>
        {/each}
      </ul>
    {/if}
  </BatchField>
  {#if confirmation.tx_hash}
    <BatchField label="Submitted transaction" value={confirmation.tx_hash} />
  {/if}
  {#if confirmation.confirmed_tx_hash}
    <BatchField label="Confirmed transaction" value={confirmation.confirmed_tx_hash} />
  {/if}
</dl>
