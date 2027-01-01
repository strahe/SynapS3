<script lang="ts">
  import { Delete02Icon, Folder01Icon, Upload01Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { createQuery } from '@tanstack/svelte-query'
  import { tick } from 'svelte'
  import { navigate, restoreListScroll, route } from '@/app/router.svelte'
  import { normalizeBucketRouteSearch } from '@/lib/bucket-route-search'
  import { errorMessage } from '@/lib/errors'
  import { bucketPrefixCrumbs } from '@/lib/s3-prefix'
  import { formatNumber } from '@/lib/utils'
  import { queries } from '@/queries'
  import BreadcrumbCurrentPage from '$lib/components/app/BreadcrumbCurrentPage.svelte'
  import CursorPagination from '$lib/components/app/CursorPagination.svelte'
  import EmptyState from '$lib/components/app/EmptyState.svelte'
  import PageError from '$lib/components/app/PageError.svelte'
  import TableSkeleton from '$lib/components/app/TableSkeleton.svelte'
  import * as Breadcrumb from '$lib/components/ui/breadcrumb/index.js'
  import { Button } from '$lib/components/ui/button/index.js'
  import DeletedObjectsTable from './DeletedObjectsTable.svelte'
  import ObjectsTable from './ObjectsTable.svelte'
  import ObjectVersionsDialog from './ObjectVersionsDialog.svelte'

  let {
    tab,
    onUpload,
  }: {
    tab: 'objects' | 'trash'
    onUpload?: () => void
  } = $props()

  const bucketName = $derived(route.bucket)
  const search = $derived(normalizeBucketRouteSearch(route.search))
  const prefix = $derived(search.prefix ?? '')
  const crumbs = $derived([{ label: bucketName, prefix: '' }, ...bucketPrefixCrumbs(prefix)])
  const marker = $derived(search.marker ?? '')
  const history = $derived.by((): string[] => {
    const markers = route.state.bucketObjectMarkers
    return Array.isArray(markers) && markers.every((value) => typeof value === 'string') ? markers : []
  })
  const trash = $derived(tab === 'trash')
  const objects = createQuery(() => queries.bucketObjects(trash ? '' : bucketName, prefix, marker))
  const deleted = createQuery(() => queries.deletedBucketObjects(trash ? bucketName : '', prefix, marker))
  const list = $derived(trash ? deleted : objects)
  const folders = $derived(objects.data?.folders ?? [])
  const files = $derived(objects.data?.objects ?? [])
  const deletedFiles = $derived(deleted.data?.objects ?? [])
  const nextMarker = $derived(list.data?.has_more ? list.data.next_marker : undefined)
  const empty = $derived(
    !list.isLoading && !marker && (trash ? !deletedFiles.length : !folders.length && !files.length)
  )
  let selection = $state.raw<{ search: typeof search; key: string }>()
  const versionsKey = $derived(selection?.search === search ? selection.key : '')
  const selectedTrashItem = $derived(trash ? deletedFiles.find((item) => item.key === versionsKey) : undefined)
  const listedVersionID = $derived(
    trash
      ? selectedTrashItem?.delete_marker_version_id
      : files.find((item) => item.key === versionsKey)?.current_version_id
  )

  restoreListScroll(() => list.isSuccess)

  function showVersions(key: string) {
    selection = { search, key }
  }

  function goToPage(folder: string, after = '', markers: string[] = []) {
    navigate(
      '/buckets/' + encodeURIComponent(bucketName),
      {
        tab: trash ? 'trash' : undefined,
        prefix: folder || undefined,
        marker: after || undefined,
      },
      { state: { bucketObjectMarkers: markers } }
    )
  }

  async function browse(folder: string) {
    goToPage(folder)
    await tick()
    window.scrollTo({ top: 0 })
  }

  function countLabel(count: number, noun: string) {
    return formatNumber(count) + ' ' + noun + (count === 1 ? '' : 's')
  }
</script>

{#snippet uploadButton(outline = false)}
  <Button size="sm" variant={outline ? 'outline' : 'default'} onclick={onUpload} disabled={!onUpload}>
    <HugeiconsIcon icon={Upload01Icon} data-icon="inline-start" />
    Upload files
  </Button>
{/snippet}

{#if !trash || prefix}
  <div class="flex min-h-8 flex-wrap items-center justify-between gap-3">
    <Breadcrumb.Root class="min-w-0">
      <Breadcrumb.List>
        {#each crumbs as crumb, i (crumb.prefix)}
          {#if i > 0}
            <Breadcrumb.Separator />
          {/if}
          <Breadcrumb.Item class="max-w-full">
            {#if i === crumbs.length - 1}
              <BreadcrumbCurrentPage>{crumb.label}</BreadcrumbCurrentPage>
            {:else}
              <Button variant="link" class="h-auto max-w-full p-0" onclick={() => browse(crumb.prefix)}>
                <span class="truncate">{crumb.label}</span>
              </Button>
            {/if}
          </Breadcrumb.Item>
        {/each}
      </Breadcrumb.List>
    </Breadcrumb.Root>
    {#if !trash}
      {@render uploadButton()}
    {/if}
  </div>
{/if}

{#if list.error}
  <PageError
    title={trash ? 'Could not load trash' : 'Could not load objects'}
    description={errorMessage(list.error)}
    onRetry={() => list.refetch()}
    retrying={list.isFetching}
  />
{:else if empty && trash}
  <EmptyState
    title="Trash is empty"
    description="Deleted objects stay here, ready to restore, until they are permanently deleted."
  >
    {#snippet icon()}
      <HugeiconsIcon icon={Delete02Icon} />
    {/snippet}
  </EmptyState>
{:else if empty}
  <EmptyState
    title={prefix ? 'This folder is empty' : 'No objects yet'}
    description="Upload files here or write them with any S3 client."
  >
    {#snippet icon()}
      <HugeiconsIcon icon={Folder01Icon} />
    {/snippet}
    {#snippet action()}
      {#if onUpload}
        {@render uploadButton(true)}
      {/if}
    {/snippet}
  </EmptyState>
{:else}
  <section
    aria-label={trash ? 'Trash' : 'Objects'}
    tabindex="-1"
    class="flex min-w-0 scroll-mt-4 flex-col gap-3 outline-none"
  >
    {#if list.isLoading}
      <TableSkeleton />
    {:else}
      {#key search}
        {#if trash}
          <DeletedObjectsTable {bucketName} {prefix} files={deletedFiles} {showVersions} />
        {:else}
          <ObjectsTable {bucketName} {prefix} {folders} {files} {browse} {showVersions} />
        {/if}
      {/key}
    {/if}
    <CursorPagination
      disabled={list.isLoading}
      summary={list.isLoading
        ? undefined
        : trash
          ? countLabel(deletedFiles.length, 'item')
          : countLabel(folders.length, 'folder') + ', ' + countLabel(files.length, 'file')}
      hasPrevious={Boolean(marker)}
      hasNext={Boolean(nextMarker)}
      onPrevious={() => goToPage(prefix, history.at(-1), history.slice(0, -1))}
      onNext={() => nextMarker && goToPage(prefix, nextMarker, [...history, marker])}
    />
  </section>
{/if}

{#if versionsKey}
  <ObjectVersionsDialog
    {bucketName}
    objectKey={versionsKey}
    {listedVersionID}
    listedRestoreID={selectedTrashItem?.restore_version_id}
    listFailed={list.isError}
    fromTrash={trash}
    onClose={() => (selection = undefined)}
  />
{/if}
