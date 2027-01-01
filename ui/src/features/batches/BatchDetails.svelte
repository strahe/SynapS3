<script lang="ts">
  import type { CommitBatchDetails } from '@/api/client'
  import { href } from '@/app/router.svelte'
  import StorageConfirmationDetails from '@/features/tasks/StorageConfirmationDetails.svelte'
  import { providerDisplayName } from '@/lib/provider-display'
  import { formatBytes } from '@/lib/utils'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import DataTableFrame from '$lib/components/app/DataTableFrame.svelte'
  import DetailField from '$lib/components/app/DetailField.svelte'
  import DetailGrid from '$lib/components/app/DetailGrid.svelte'
  import DetailSection from '$lib/components/app/DetailSection.svelte'
  import { tableHeaderRowClassName } from '$lib/components/app/table'
  import * as Alert from '$lib/components/ui/alert/index.js'
  import * as Table from '$lib/components/ui/table/index.js'

  let { batch }: { batch: CommitBatchDetails } = $props()

  function versionNote(file: NonNullable<CommitBatchDetails['members'][number]['file']>) {
    const source = file.source === 'deleted' ? 'Deleted object' : file.source === 'historical' ? 'Previous version' : ''
    const versions = file.other_versions === 1 ? '1 other version' : `${file.other_versions} other versions`
    return [source, file.other_versions > 0 ? versions : ''].filter(Boolean).join(' · ')
  }
</script>

{#snippet timestamp(label: string, value: string | null)}
  {#if value}
    <DetailField {label}>
      <time datetime={value}>{new Date(value).toLocaleString()}</time>
    </DetailField>
  {/if}
{/snippet}

<DetailSection title="Overview">
  <DetailGrid>
    <DetailField label="Batch ID">
      <CopyableValue label="Batch ID" value={batch.request_id} monospace maxLength={24} />
    </DetailField>
    <DetailField label="Bucket">
      <a href={href('/buckets/' + encodeURIComponent(batch.bucket_name))} class="font-medium hover:underline">
        {batch.bucket_name}
      </a>
    </DetailField>
    <DetailField label="Provider">
      <CopyableValue
        label="Provider"
        value={batch.provider_id}
        displayValue={providerDisplayName(batch.provider_id, batch.provider_name)}
        maxLength={28}
      />
    </DetailField>
    {#if batch.data_set_id !== null}
      <DetailField label="Data set">
        <CopyableValue label="Data set ID" value={batch.data_set_id} monospace />
      </DetailField>
    {/if}
    {#if batch.task_id !== null}
      <DetailField label="Task">
        <CopyableValue label="Task ID" value={String(batch.task_id)} monospace />
      </DetailField>
    {/if}
    {#if batch.tx_hash}
      <DetailField label="Submitted transaction">
        <CopyableValue label="Submitted transaction" value={batch.tx_hash} monospace maxLength={32} />
      </DetailField>
    {/if}
    {#if batch.confirmed_tx_hash}
      <DetailField label="Confirmed transaction">
        <CopyableValue label="Confirmed transaction" value={batch.confirmed_tx_hash} monospace maxLength={32} />
      </DetailField>
    {/if}
  </DetailGrid>
</DetailSection>

<DetailSection title="Pieces">
  {#if batch.members.length === 0}
    <p class="text-muted-foreground">No pieces in this batch.</p>
  {:else}
    <DataTableFrame>
      <Table.Root>
        <Table.Header>
          <Table.Row class={tableHeaderRowClassName}>
            <Table.Head class="px-3">Object</Table.Head>
            <Table.Head class="px-3 text-right">Size</Table.Head>
            <Table.Head class="px-3">Piece CID</Table.Head>
          </Table.Row>
        </Table.Header>
        <Table.Body>
          {#each batch.members as member (member.content_id)}
            <Table.Row>
              <Table.Cell class="w-[45%] max-w-0 px-3 whitespace-normal">
                {#if member.file}
                  {const note = $derived(versionNote(member.file))}
                  <div class="flex flex-col gap-1">
                    <CopyableValue label="Object key" value={member.file.key} maxLength={24} />
                    {#if note}
                      <span class="text-muted-foreground">{note}</span>
                    {/if}
                  </div>
                {:else}
                  <span class="text-muted-foreground">Object unavailable</span>
                {/if}
              </Table.Cell>
              <Table.Cell class="px-3 text-right tabular-nums">
                {member.size === null ? '—' : formatBytes(member.size)}
              </Table.Cell>
              <Table.Cell class="w-[35%] max-w-0 px-3">
                <CopyableValue label="Piece CID" value={member.piece_cid} monospace maxLength={20} />
              </Table.Cell>
            </Table.Row>
          {/each}
        </Table.Body>
      </Table.Root>
    </DataTableFrame>
  {/if}
</DetailSection>

<DetailSection title="Submission">
  <DetailGrid>
    {@render timestamp('Requested', batch.seal_requested_at)}
    {@render timestamp('Submitted', batch.submitted_at)}
    {@render timestamp('Confirmed', batch.confirmed_at)}
  </DetailGrid>
  {#if batch.status_message}
    <p class="text-muted-foreground">{batch.status_message}</p>
  {/if}
  {#if batch.last_error}
    <Alert.Root variant="destructive">
      <Alert.Title>Batch needs attention</Alert.Title>
      <Alert.Description class="min-w-0">
        <CopyableValue label="Batch error" value={batch.last_error} maxLength={120} />
      </Alert.Description>
    </Alert.Root>
  {/if}
  {#if batch.task?.storage_confirmation}
    <StorageConfirmationDetails confirmation={batch.task.storage_confirmation} />
  {/if}
  {#if batch.can_seal}
    <p class="text-muted-foreground">
      Smaller batches may increase transaction costs. Confirmation is required before cached data can be removed.
    </p>
  {/if}
</DetailSection>
