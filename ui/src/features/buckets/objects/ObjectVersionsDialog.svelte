<script lang="ts">
  import { Delete02Icon, Download01Icon, FingerPrintIcon, RotateLeft01Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { createQuery, type MutationState, useMutationState } from '@tanstack/svelte-query'
  import { api, type ObjectVersionItem } from '@/api/client'
  import { type PreviousVersionPage, previousPagesExclude } from '@/lib/object-version-cache'
  import { formatBytes } from '@/lib/utils'
  import { type ObjectVersionTarget, queries } from '@/queries'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import CursorPagination from '$lib/components/app/CursorPagination.svelte'
  import DataTableFrame from '$lib/components/app/DataTableFrame.svelte'
  import OptionalCopyableValue from '$lib/components/app/OptionalCopyableValue.svelte'
  import PageError from '$lib/components/app/PageError.svelte'
  import RelativeTime from '$lib/components/app/RelativeTime.svelte'
  import RowActionItem from '$lib/components/app/RowActionItem.svelte'
  import RowActionsMenu from '$lib/components/app/RowActionsMenu.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import { tableHeaderRowClassName } from '$lib/components/app/table'
  import * as Dialog from '$lib/components/ui/dialog/index.js'
  import * as DropdownMenu from '$lib/components/ui/dropdown-menu/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'
  import * as Table from '$lib/components/ui/table/index.js'
  import LocationBadges from './LocationBadges.svelte'
  import ObjectProvenanceDialog from './ObjectProvenanceDialog.svelte'
  import ObjectStatusIcon from './ObjectStatusIcon.svelte'
  import VersionActionDialog from './VersionActionDialog.svelte'

  let {
    bucketName,
    objectKey,
    listedVersionID,
    listedRestoreID,
    listFailed,
    fromTrash,
    onClose,
  }: {
    bucketName: string
    objectKey: string
    listedVersionID?: string
    listedRestoreID?: string
    listFailed: boolean
    fromTrash: boolean
    onClose: () => void
  } = $props()

  let title = $state<HTMLHeadingElement | null>(null)
  let viewport = $state<HTMLDivElement | null>(null)
  let pageStack = $state.raw<PreviousVersionPage[]>([])
  let provenanceID = $state('')
  let restoredID = $state<string>()
  const expectedID = $derived(listedVersionID ?? (fromTrash ? restoredID : undefined))
  const previousPages = $derived(expectedID && pageStack.some((page) => page.currentID !== expectedID) ? [] : pageStack)
  const versions = createQuery(() => queries.bucketObjectVersions(bucketName, objectKey, previousPages))
  const nextMarker = $derived(
    versions.data?.has_more && (!expectedID || expectedID === versions.data.current_version_id)
      ? versions.data.next_version_marker
      : undefined
  )
  const currentVersionID = $derived(
    !listFailed && expectedID === versions.data?.current_version_id ? expectedID : undefined
  )
  const firstAvailableIndex = $derived.by(() => {
    const page = versions.data
    const latest = listedRestoreID
    if (!page || !currentVersionID || !latest) return 0
    const index = page.versions.findIndex((item) => item.version_id === latest)
    if (index >= 0) return index
    return previousPagesExclude(previousPages, currentVersionID, latest) ? page.versions.length : 0
  })
  const pending = useMutationState<MutationState<unknown, Error, ObjectVersionTarget>>({
    filters: { mutationKey: ['objectVersion'], status: 'pending' },
  })

  function isPending(versionID: string) {
    return pending.some(
      ({ variables }) =>
        variables?.name === bucketName && variables.key === objectKey && variables.versionID === versionID
    )
  }

  function nextPage() {
    if (!nextMarker || !versions.data) return
    const dataIDs = versions.data.versions.filter((item) => !item.is_delete_marker).map((item) => item.version_id)
    const currentID =
      versions.data.versions.at(-1)?.version_id === nextMarker ? versions.data.current_version_id : undefined
    pageStack = [...previousPages, { cursor: nextMarker, currentID, dataIDs }]
  }
</script>

{#snippet actions(version: ObjectVersionItem, currentID: string | undefined)}
  <!-- biome-ignore lint/style/useConst: Event handlers reassign this state. -->
  {let review = $state.raw<{ action: 'restore' | 'delete'; currentID: string }>()}
  {const busy = $derived(isPending(version.version_id))}
  <RowActionsMenu label={version.version_id}>
    <RowActionItem
      href={api.getObjectDownloadUrl(bucketName, objectKey, version.version_id)}
      aria-label="Download {objectKey} version {version.version_id}"
    >
      <HugeiconsIcon icon={Download01Icon} data-icon="inline-start" /> Download
    </RowActionItem>
    <RowActionItem onSelect={() => (provenanceID = version.version_id)}>
      <HugeiconsIcon icon={FingerPrintIcon} data-icon="inline-start" /> Provenance
    </RowActionItem>
    {#if !version.is_current}
      <RowActionItem
        disabled={!currentID || busy}
        onSelect={() => {
          if (currentID && !busy) review = { action: 'restore', currentID }
        }}
      >
        <HugeiconsIcon icon={RotateLeft01Icon} data-icon="inline-start" /> Restore as new version
      </RowActionItem>
    {/if}
    <DropdownMenu.Separator />
    <RowActionItem
      variant="destructive"
      disabled={!currentID || busy}
      onSelect={() => {
        if (currentID && !busy) review = { action: 'delete', currentID }
      }}
    >
      <HugeiconsIcon icon={Delete02Icon} data-icon="inline-start" /> Permanently delete
    </RowActionItem>
  </RowActionsMenu>
  {#if review && review.currentID === currentID}
    <VersionActionDialog
      {bucketName}
      {objectKey}
      {version}
      action={review.action}
      currentVersionID={review.currentID}
      onClose={() => (review = undefined)}
      onRestored={(id) => {
        restoredID = id
        pageStack = []
      }}
    />
  {/if}
{/snippet}

<Dialog.Root
  bind:open={
    () => true,
    (open) => {
      if (!open) onClose()
    }
  }
>
  <Dialog.Content
    class="max-h-[calc(100dvh-2rem)] overflow-y-auto sm:max-w-6xl [&>*]:min-w-0"
    onOpenAutoFocus={(event) => {
      event.preventDefault()
      title?.focus({ preventScroll: true })
    }}
  >
    <Dialog.Header>
      <Dialog.Title bind:ref={title} tabindex={-1} class="outline-none">Object versions</Dialog.Title>
      <Dialog.Description class="sr-only">Object versions for selected object.</Dialog.Description>
      <div class="pr-8 text-muted-foreground">
        <CopyableValue label="Object key" value={objectKey} monospace maxLength={objectKey.length} />
      </div>
    </Dialog.Header>
    {#if versions.isLoading}
      <div class="flex h-40 items-center justify-center"><Spinner aria-label="Loading" /></div>
    {:else if versions.error}
      <PageError
        title="Could not load object versions"
        onRetry={() => versions.refetch()}
        retrying={versions.isFetching}
      />
    {:else}
      <DataTableFrame bind:ref={viewport} class="max-h-[65vh] overflow-y-auto">
        <Table.Root class="min-w-[940px] table-fixed">
          <Table.Header>
            <Table.Row class={tableHeaderRowClassName}>
              <Table.Head class="w-[22%] px-3">Version</Table.Head>
              <Table.Head class="w-[8%] px-3 text-right">Size</Table.Head>
              <Table.Head class="w-[15%] px-3">Location</Table.Head>
              <Table.Head class="w-[18%] px-3">ETag</Table.Head>
              <Table.Head class="w-[20%] px-3">Piece CID</Table.Head>
              <Table.Head class="w-[10%] px-3">Created</Table.Head>
              <Table.Head class="w-[7%] px-3 text-right"><span class="sr-only">Actions</span></Table.Head>
            </Table.Row>
          </Table.Header>
          <Table.Body>
            {#each versions.data?.versions ?? [] as version, index (version.version_id)}
              <Table.Row>
                <Table.Cell class="overflow-hidden px-3">
                  <div class="flex min-w-0 items-center gap-2">
                    <CopyableValue label="Version" value={version.version_id} monospace maxLength={22} />
                    {#if version.is_delete_marker}
                      <StatusBadge tone="neutral" class="shrink-0">Delete marker</StatusBadge>
                    {:else}
                      <ObjectStatusIcon
                        {bucketName}
                        versionID={version.version_id}
                        state={version.state}
                        status={version.status}
                        progress={version.progress}
                      />
                    {/if}
                    {#if version.is_current}
                      <StatusBadge tone="success" class="shrink-0">Current</StatusBadge>
                    {/if}
                  </div>
                </Table.Cell>
                <Table.Cell class="overflow-hidden px-3 text-right">{formatBytes(version.size)}</Table.Cell>
                <Table.Cell class="overflow-hidden px-3"><LocationBadges location={version.location} /></Table.Cell>
                <Table.Cell class="overflow-hidden px-3">
                  <CopyableValue label="ETag" value={version.etag} monospace maxLength={22} />
                </Table.Cell>
                <Table.Cell class="overflow-hidden px-3">
                  <OptionalCopyableValue label="Piece CID" value={version.piece_cid} />
                </Table.Cell>
                <Table.Cell class="truncate px-3"><RelativeTime value={version.created_at} /></Table.Cell>
                <Table.Cell class="px-3 text-right">
                  {#if !version.is_delete_marker}
                    {const currentID = $derived(index < firstAvailableIndex ? undefined : currentVersionID)}
                    {#key currentID}
                      {@render actions(version, currentID)}
                    {/key}
                  {/if}
                </Table.Cell>
              </Table.Row>
            {:else}
              <Table.Row>
                <Table.Cell colspan={7} class="h-20 text-center">
                  <span class="text-muted-foreground">No versions found</span>
                </Table.Cell>
              </Table.Row>
            {/each}
          </Table.Body>
        </Table.Root>
      </DataTableFrame>
    {/if}
    <CursorPagination
      scrollTarget={viewport}
      hasPrevious={previousPages.length > 0}
      hasNext={Boolean(nextMarker)}
      onPrevious={() => (pageStack = previousPages.slice(0, -1))}
      onNext={nextPage}
    />

    <ObjectProvenanceDialog
      {bucketName}
      {objectKey}
      versionID={provenanceID}
      open={Boolean(provenanceID)}
      onOpenChange={(next) => {
        if (!next) provenanceID = ''
      }}
    />
  </Dialog.Content>
</Dialog.Root>
