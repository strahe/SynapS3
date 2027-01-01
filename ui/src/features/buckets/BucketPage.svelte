<script lang="ts">
  import { createQuery, useQueryClient } from '@tanstack/svelte-query'
  import { href, navigate, route } from '@/app/router.svelte'
  import { bucketCopyPolicyLabel } from '@/lib/bucket-copy-policy'
  import { type BucketRouteSearch, bucketTabs, normalizeBucketRouteSearch } from '@/lib/bucket-route-search'
  import { bucketStatusLabel } from '@/lib/display-labels'
  import { errorMessage } from '@/lib/errors'
  import { ownerLabel } from '@/lib/s3-owner'
  import { bucketStatusTone } from '@/lib/status'
  import { formatBytes, formatNumber } from '@/lib/utils'
  import { queries } from '@/queries'
  import BreadcrumbCurrentPage from '$lib/components/app/BreadcrumbCurrentPage.svelte'
  import PageError from '$lib/components/app/PageError.svelte'
  import PageHeader from '$lib/components/app/PageHeader.svelte'
  import RefreshButton from '$lib/components/app/RefreshButton.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import TableSkeleton from '$lib/components/app/TableSkeleton.svelte'
  import * as Breadcrumb from '$lib/components/ui/breadcrumb/index.js'
  import * as Tabs from '$lib/components/ui/tabs/index.js'
  import BucketHealthBadge from './BucketHealthBadge.svelte'
  import ObjectBrowser from './objects/ObjectBrowser.svelte'
  import UploadObjectsDialog from './objects/UploadObjectsDialog.svelte'
  import BucketSettings from './settings/BucketSettings.svelte'
  import BucketStorage from './storage/BucketStorage.svelte'

  const client = useQueryClient()
  const name = $derived(route.bucket)
  const search = $derived(normalizeBucketRouteSearch(route.search))
  const tab = $derived(search.tab ?? 'objects')
  const bucket = createQuery(() => queries.bucket(name))
  const data = $derived(bucket.data)
  const users = createQuery(() => queries.s3Users(Boolean(data)))
  let uploadOpen = $state(false)
  let uploadSource = $state.raw<BucketRouteSearch>({})

  function openUpload() {
    uploadSource = search
    uploadOpen = true
  }

  function uploadCompleted() {
    if (
      tab === 'objects' &&
      search.marker &&
      search.marker === uploadSource.marker &&
      search.prefix === uploadSource.prefix
    ) {
      navigate(route.pathname, { prefix: search.prefix })
    }
  }

  function selectTab(value: string) {
    const next = bucketTabs.find((candidate) => candidate === value)
    if (!next || next === tab) return
    navigate(route.pathname, {
      tab: next === 'objects' ? undefined : next,
      prefix: next === 'objects' || next === 'trash' ? search.prefix : undefined,
    })
  }

  function refresh() {
    for (const key of ['bucket', 'objects', 'deletedObjects', 'bucketStorageRiskVersions']) {
      void client.invalidateQueries({ queryKey: [key, name] })
    }
  }
</script>

<div class="flex min-w-0 flex-col gap-6 p-6">
  <div class="flex min-w-0 flex-col gap-2">
    <Breadcrumb.Root>
      <Breadcrumb.List>
        <Breadcrumb.Item><Breadcrumb.Link href={href('/buckets')}>Buckets</Breadcrumb.Link></Breadcrumb.Item>
        <Breadcrumb.Separator />
        <Breadcrumb.Item class="min-w-0">
          <BreadcrumbCurrentPage class="truncate">{name}</BreadcrumbCurrentPage>
        </Breadcrumb.Item>
      </Breadcrumb.List>
    </Breadcrumb.Root>
    <PageHeader title={name}>
      {#snippet meta()}
        {#if data}
          <StatusBadge tone={bucketStatusTone(data.status)}>{bucketStatusLabel(data.status)}</StatusBadge>
          <BucketHealthBadge health={data.storage_health} />
        {/if}
      {/snippet}
      {#snippet actions()}
        <RefreshButton onClick={refresh} refreshing={bucket.isFetching} />
      {/snippet}
    </PageHeader>
    {#if data?.setup_message}
      <p class="text-sm text-muted-foreground">{data.setup_message}</p>
    {/if}
  </div>

  {#if bucket.error}
    <PageError
      title="Could not load bucket details"
      description={errorMessage(bucket.error)}
      onRetry={() => bucket.refetch()}
      retrying={bucket.isFetching}
    />
  {/if}

  <Tabs.Root bind:value={() => tab, selectTab} class="min-w-0 gap-6">
    <div class="flex min-w-0 flex-col gap-3 lg:flex-row lg:items-center lg:justify-between">
      <Tabs.List class="max-w-full shrink-0 justify-start overflow-x-auto">
        <Tabs.Trigger value="objects">Objects</Tabs.Trigger>
        <Tabs.Trigger value="trash">Trash</Tabs.Trigger>
        <Tabs.Trigger value="storage">Storage</Tabs.Trigger>
        <Tabs.Trigger value="settings">Settings</Tabs.Trigger>
      </Tabs.List>
      {#if data}
        <div class="flex min-w-0 flex-wrap items-center gap-x-2 gap-y-1 text-xs text-muted-foreground">
          <span>{formatNumber(data.object_count)} {data.object_count === 1 ? 'object' : 'objects'}</span>
          <span aria-hidden="true">·</span>
          <span>{formatBytes(data.total_size_bytes)}</span>
          <span aria-hidden="true">·</span>
          <span>{bucketCopyPolicyLabel(data)}</span>
          <span aria-hidden="true">·</span>
          <span class="min-w-0 wrap-anywhere">Owner {ownerLabel(data.owner_access_key, users.data)}</span>
        </div>
      {/if}
    </div>

    <Tabs.Content value={tab} class="flex min-w-0 flex-col gap-4">
      {#if tab === 'objects' || tab === 'trash'}
        <ObjectBrowser {tab} onUpload={data?.status === 'ready' ? openUpload : undefined} />
      {:else if !data}
        {#if bucket.isLoading}
          <TableSkeleton />
        {/if}
      {:else if tab === 'settings'}
        <BucketSettings bucket={data} users={users.data ?? []} readFailed={bucket.isError} />
      {:else}
        <BucketStorage bucket={data} />
      {/if}
    </Tabs.Content>
  </Tabs.Root>
  <UploadObjectsDialog
    bucketName={name}
    prefix={uploadSource.prefix ?? ''}
    maxObjectSize={data?.max_object_size}
    bind:open={uploadOpen}
    onUploaded={uploadCompleted}
  />
</div>
