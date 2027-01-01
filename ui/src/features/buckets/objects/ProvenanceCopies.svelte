<script lang="ts">
  import type { ObjectProvenanceCopy, ObjectUploadCopyStatus } from '@/api/client'
  import { href } from '@/app/router.svelte'
  import RetryButton from '@/features/tasks/RetryButton.svelte'
  import { copyHealthInfoTitle, copyHealthStatusLabel, copyHealthStatusTone } from '@/lib/copy-health'
  import type { StatusTone } from '@/lib/status'
  import {
    type StorageConfirmationAttentionView,
    storageConfirmationAttentionView,
    storageConfirmationRetryNote,
    storageConfirmationTasksSearch,
  } from '@/lib/storage-confirmation-attention'
  import { replicaLabel, transferMethodLabel } from '@/lib/storage-status-labels'
  import { formatBytes, timeAgo } from '@/lib/utils'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import DataTableFrame from '$lib/components/app/DataTableFrame.svelte'
  import OptionalCopyableValue from '$lib/components/app/OptionalCopyableValue.svelte'
  import ProviderIdentityCell from '$lib/components/app/ProviderIdentityCell.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import TransactionHashes from '$lib/components/app/TransactionHashes.svelte'
  import { tableHeaderRowClassName } from '$lib/components/app/table'
  import * as Table from '$lib/components/ui/table/index.js'

  let { copies }: { copies: ObjectProvenanceCopy[] } = $props()
  const statuses = {
    pending: { label: 'Waiting', tone: 'neutral' },
    piece_ready: { label: 'Ready', tone: 'info' },
    committing: { label: 'Submitting', tone: 'info' },
    committed: { label: 'Stored', tone: 'success' },
    failed: { label: 'Failed', tone: 'danger' },
  } satisfies Record<ObjectUploadCopyStatus, { label: string; tone: StatusTone }>
</script>

{#snippet attentionDetails(copy: ObjectProvenanceCopy, attention: StorageConfirmationAttentionView)}
  <details class="mt-1 max-w-72 text-xs whitespace-normal text-muted-foreground">
    <summary class="cursor-pointer wrap-anywhere text-status-warning">
      {attention.label}{copy.attention_at ? ' · ' + timeAgo(copy.attention_at) : ''}
    </summary>
    <div class="mt-2 flex flex-col gap-2 rounded-md border bg-muted/30 p-2">
      {#if copy.submit_error}
        <div>
          <div>Provider response</div>
          <CopyableValue label="Provider response" value={copy.submit_error} maxLength={60} />
        </div>
      {/if}
      <p>
        Use Retry in
        <a href={href('/tasks', storageConfirmationTasksSearch)} class="text-foreground underline"> Tasks </a>.
        {storageConfirmationRetryNote}
      </p>
      {#if !attention.known}
        <div>
          <div>Reason code</div>
          <CopyableValue label="Confirmation reason code" value={attention.reasonCode} monospace maxLength={28} />
        </div>
      {/if}
    </div>
  </details>
{/snippet}

<DataTableFrame class="shrink-0">
  <h3 class="border-b px-3 py-2 text-sm font-semibold">Replicas</h3>
  <Table.Root class="min-w-[1080px]">
    <Table.Header>
      <Table.Row class={tableHeaderRowClassName}>
        <Table.Head class="px-3">Replica</Table.Head>
        <Table.Head class="px-3">Transfer</Table.Head>
        <Table.Head class="px-3">Status</Table.Head>
        <Table.Head class="px-3">Health</Table.Head>
        <Table.Head class="px-3">Provider</Table.Head>
        <Table.Head class="px-3">Data set ID</Table.Head>
        <Table.Head class="px-3">Piece ID</Table.Head>
        <Table.Head class="px-3">New data set</Table.Head>
        <Table.Head class="px-3">Retrieval URL</Table.Head>
        <Table.Head class="px-3">Recovery</Table.Head>
      </Table.Row>
    </Table.Header>
    <Table.Body>
      {#each copies as copy (copy.copy_id)}
        <Table.Row>
          <Table.Cell class="px-3"><span class="font-mono">{replicaLabel(copy.copy_index)}</span></Table.Cell>
          <Table.Cell class="px-3">
            {transferMethodLabel(copy.transfer_method)}
            {#if copy.transfer_method === 'cache_restore' && copy.progress && copy.status !== 'committed'}
              <div class="text-muted-foreground">
                {formatBytes(copy.progress.uploaded_bytes)} of
                {formatBytes(copy.progress.total_bytes)} uploaded{#if copy.progress.percent !== undefined}
                  · {copy.progress.percent}%
                {/if}
              </div>
            {/if}
          </Table.Cell>
          <Table.Cell class="px-3">
            <StatusBadge tone={copy.attention_code ? 'warning' : statuses[copy.status].tone}>
              {copy.attention_code ? 'Needs review' : statuses[copy.status].label}
            </StatusBadge>
            {#if copy.last_error}
              <div class="mt-1"><CopyableValue label="Last error" value={copy.last_error} maxLength={60} /></div>
            {/if}
            {#if copy.attention_code}
              {@render attentionDetails(copy, storageConfirmationAttentionView(copy.attention_code))}
            {/if}
          </Table.Cell>
          <Table.Cell class="px-3">
            <span class="inline-flex" title={copyHealthInfoTitle(copy.health)}>
              <StatusBadge tone={copyHealthStatusTone(copy.health)}>
                {copyHealthStatusLabel(copy.health.status)}
              </StatusBadge>
            </span>
          </Table.Cell>
          <Table.Cell class="px-3">
            <ProviderIdentityCell providerID={copy.provider_id} identity={copy.provider_identity} />
          </Table.Cell>
          <Table.Cell class="px-3">
            <OptionalCopyableValue label="Data set ID" value={copy.data_set_id} />
            {#if copy.tx_hash || copy.confirmed_tx_hash}
              <details class="mt-2">
                <summary class="cursor-pointer">Transactions</summary>
                <TransactionHashes txHash={copy.tx_hash} confirmedTxHash={copy.confirmed_tx_hash} />
              </details>
            {/if}
          </Table.Cell>
          <Table.Cell class="px-3"><OptionalCopyableValue label="Piece ID" value={copy.piece_id} /></Table.Cell>
          <Table.Cell class="px-3">{copy.is_new_data_set ? 'Yes' : 'No'}</Table.Cell>
          <Table.Cell class="max-w-72 overflow-hidden px-3">
            <OptionalCopyableValue
              label="Retrieval URL"
              value={copy.retrieval_url}
              linkHref={copy.retrieval_url}
              maxLength={36}
            />
          </Table.Cell>
          <Table.Cell class="px-3">
            {#if copy.retryable}
              <RetryButton taskID={copy.retry_task_id} />
            {:else}
              <span class="text-muted-foreground">{copy.retry_unavailable_reason || '—'}</span>
            {/if}
          </Table.Cell>
        </Table.Row>
      {:else}
        <Table.Row>
          <Table.Cell colspan={10} class="h-20 text-center">
            <span class="text-muted-foreground">No replicas recorded</span>
          </Table.Cell>
        </Table.Row>
      {/each}
    </Table.Body>
  </Table.Root>
</DataTableFrame>
