<script lang="ts">
  import { createQuery } from '@tanstack/svelte-query'
  import { copyHealthSummaryLabel, copyHealthSummaryTitle } from '@/lib/copy-health'
  import { objectStateLabel } from '@/lib/storage-status-labels'
  import { queries } from '@/queries'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import DetailField from '$lib/components/app/DetailField.svelte'
  import DetailGrid from '$lib/components/app/DetailGrid.svelte'
  import OptionalCopyableValue from '$lib/components/app/OptionalCopyableValue.svelte'
  import PageError from '$lib/components/app/PageError.svelte'
  import RelativeTime from '$lib/components/app/RelativeTime.svelte'
  import { uploadProgressPercent } from '$lib/components/app/UploadProgressRing.svelte'
  import * as Dialog from '$lib/components/ui/dialog/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'
  import ProvenanceCopies from './ProvenanceCopies.svelte'

  let {
    bucketName,
    objectKey,
    versionID,
    open,
    onOpenChange,
  }: {
    bucketName: string
    objectKey: string
    versionID: string
    open: boolean
    onOpenChange: (open: boolean) => void
  } = $props()

  const provenance = createQuery(() => queries.objectProvenance(bucketName, versionID, open))
  const data = $derived(provenance.data)
  let title = $state<HTMLHeadingElement | null>(null)
</script>

<Dialog.Root bind:open={() => open, onOpenChange}>
  <Dialog.Content
    class="max-h-[calc(100dvh-2rem)] overflow-y-auto sm:max-w-5xl [&>*]:min-w-0"
    onOpenAutoFocus={(event) => {
      event.preventDefault()
      title?.focus({ preventScroll: true })
    }}
  >
    <Dialog.Header>
      <Dialog.Title bind:ref={title} tabindex={-1} class="outline-none">Storage provenance</Dialog.Title>
      <Dialog.Description class="sr-only">Storage provenance for selected object version.</Dialog.Description>
      <div class="flex min-w-0 flex-col gap-1 pr-8 text-muted-foreground">
        <CopyableValue label="Object key" value={objectKey} monospace maxLength={objectKey.length} />
        <CopyableValue label="Version" value={versionID} monospace maxLength={versionID.length} />
      </div>
    </Dialog.Header>

    {#if provenance.isLoading}
      <div class="flex h-40 items-center justify-center"><Spinner aria-label="Loading" /></div>
    {:else if provenance.error}
      <PageError
        title="Could not load provenance"
        onRetry={() => provenance.refetch()}
        retrying={provenance.isFetching}
      />
    {:else if data}
      <div class="flex max-h-[70vh] flex-col gap-4 overflow-y-auto pr-1">
        <div class="rounded-lg border p-3">
          <DetailGrid class="@xl:grid-cols-4">
            <DetailField label="Object status">
              {objectStateLabel(data.state, data.status, uploadProgressPercent(data.progress))}
            </DetailField>
            {#if data.state !== 'empty'}
              <DetailField label="Replicas">{data.success_copies} / {data.requested_copies}</DetailField>
              <DetailField label="Replica health">
                <span title={copyHealthSummaryTitle(data.copy_health)}>{copyHealthSummaryLabel(data.copy_health)}</span>
              </DetailField>
            {/if}
            <DetailField label="Updated"><RelativeTime value={data.updated_at} /></DetailField>
            {#if data.state !== 'empty'}
              <DetailField label="Piece CID" wide>
                <OptionalCopyableValue label="Piece CID" value={data.piece_cid} maxLength={72} />
              </DetailField>
            {/if}
          </DetailGrid>
        </div>
        {#if data.state !== 'empty'}
          <ProvenanceCopies copies={data.copies} />
        {/if}
      </div>
    {/if}
  </Dialog.Content>
</Dialog.Root>
