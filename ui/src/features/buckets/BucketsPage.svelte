<script lang="ts">
  import { Add01Icon, Database01Icon, FolderOpenIcon, HardDriveIcon, Settings01Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { createQuery, useQueryClient } from '@tanstack/svelte-query'
  import { internalRootOwnerAccessKey } from '@/api/client'
  import { href, navigate } from '@/app/router.svelte'
  import { bucketCopyPolicyLabel, minimumDurableCopiesLabel } from '@/lib/bucket-copy-policy'
  import { bucketEncryptionLabel } from '@/lib/bucket-encryption'
  import { bucketStatusLabel } from '@/lib/display-labels'
  import { errorMessage } from '@/lib/errors'
  import { ownerLabel } from '@/lib/s3-owner'
  import { bucketStatusTone } from '@/lib/status'
  import { formatBytes, formatNumber } from '@/lib/utils'
  import { queries } from '@/queries'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import DataTableFrame from '$lib/components/app/DataTableFrame.svelte'
  import EmptyState from '$lib/components/app/EmptyState.svelte'
  import PageError from '$lib/components/app/PageError.svelte'
  import PageHeader from '$lib/components/app/PageHeader.svelte'
  import RefreshButton from '$lib/components/app/RefreshButton.svelte'
  import RelativeTime from '$lib/components/app/RelativeTime.svelte'
  import RowActionItem from '$lib/components/app/RowActionItem.svelte'
  import RowActionsMenu from '$lib/components/app/RowActionsMenu.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import TableSkeleton from '$lib/components/app/TableSkeleton.svelte'
  import { rowClick, tableHeaderRowClassName } from '$lib/components/app/table'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Table from '$lib/components/ui/table/index.js'
  import BucketHealthBadge from './BucketHealthBadge.svelte'
  import CreateBucketDialog from './CreateBucketDialog.svelte'

  const client = useQueryClient()
  const buckets = createQuery(() => queries.buckets())
  const users = createQuery(() => queries.s3Users())
  let createOpen = $state(false)
</script>

<div class="flex min-w-0 flex-col gap-6 p-6">
  <PageHeader title="Buckets">
    {#snippet actions()}
      <RefreshButton
        onClick={() => client.invalidateQueries({ queryKey: ['buckets'] })}
        refreshing={buckets.isFetching}
      />
      <Button size="sm" onclick={() => (createOpen = true)}>
        <HugeiconsIcon icon={Add01Icon} data-icon="inline-start" />
        Create bucket
      </Button>
    {/snippet}
  </PageHeader>

  {#if buckets.isLoading}
    <TableSkeleton />
  {:else if buckets.error}
    <PageError
      title="Could not load buckets"
      description={errorMessage(buckets.error)}
      onRetry={() => buckets.refetch()}
      retrying={buckets.isFetching}
    />
  {:else if !buckets.data?.length}
    <EmptyState title="No buckets yet" description="Create a bucket here or with any S3 client.">
      {#snippet icon()}
        <HugeiconsIcon icon={Database01Icon} />
      {/snippet}
      {#snippet action()}
        <Button size="sm" variant="outline" onclick={() => (createOpen = true)}>
          <HugeiconsIcon icon={Add01Icon} data-icon="inline-start" />
          Create bucket
        </Button>
      {/snippet}
    </EmptyState>
  {:else}
    <DataTableFrame>
      <Table.Root class="min-w-[960px]">
        <Table.Header>
          <Table.Row class={tableHeaderRowClassName}>
            <Table.Head class="px-4">Name</Table.Head>
            <Table.Head class="px-4">Owner</Table.Head>
            <Table.Head class="px-4">Replicas</Table.Head>
            <Table.Head class="px-4">Storage health</Table.Head>
            <Table.Head class="px-4">Status</Table.Head>
            <Table.Head class="px-4 text-right">Objects</Table.Head>
            <Table.Head class="px-4 text-right">Size</Table.Head>
            <Table.Head class="px-4">Created</Table.Head>
            <Table.Head class="w-12 px-4"><span class="sr-only">Actions</span></Table.Head>
          </Table.Row>
        </Table.Header>
        <Table.Body>
          {#each buckets.data as bucket (bucket.id)}
            {const path = $derived('/buckets/' + encodeURIComponent(bucket.name))}
            {const owner = $derived(bucket.owner_access_key)}
            <Table.Row class="cursor-pointer" onclick={rowClick(() => navigate(path))}>
              <Table.Cell class="px-4">
                <div class="flex items-center gap-2">
                  <a href={href(path)} class="font-medium hover:underline">{bucket.name}</a>
                  {#if bucket.encrypted}
                    <StatusBadge>{bucketEncryptionLabel(true)}</StatusBadge>
                  {/if}
                </div>
              </Table.Cell>
              <Table.Cell class="max-w-64 px-4">
                {#if !owner}
                  <StatusBadge tone="warning">Unassigned</StatusBadge>
                {:else if owner === internalRootOwnerAccessKey}
                  <StatusBadge>Internal root</StatusBadge>
                {:else}
                  <div class="max-w-56">
                    <CopyableValue
                      label="Owner access key"
                      value={owner}
                      displayValue={ownerLabel(owner, users.data)}
                      maxLength={28}
                    />
                  </div>
                {/if}
              </Table.Cell>
              <Table.Cell class="px-4">
                <div>{bucketCopyPolicyLabel(bucket)}</div>
                <div class="text-muted-foreground">Release cache after {minimumDurableCopiesLabel(bucket)}</div>
              </Table.Cell>
              <Table.Cell class="px-4"><BucketHealthBadge health={bucket.storage_health} /></Table.Cell>
              <Table.Cell class="px-4">
                <div class="flex max-w-64 flex-col items-start gap-1">
                  <StatusBadge tone={bucketStatusTone(bucket.status)}>{bucketStatusLabel(bucket.status)}</StatusBadge>
                  {#if bucket.setup_message}
                    <p class="whitespace-normal text-muted-foreground">{bucket.setup_message}</p>
                  {/if}
                </div>
              </Table.Cell>
              <Table.Cell class="px-4 text-right tabular-nums">{formatNumber(bucket.object_count)}</Table.Cell>
              <Table.Cell class="px-4 text-right tabular-nums">{formatBytes(bucket.total_size_bytes)}</Table.Cell>
              <Table.Cell class="px-4"><RelativeTime value={bucket.created_at} /></Table.Cell>
              <Table.Cell class="px-4 text-right">
                <RowActionsMenu label={bucket.name}>
                  <RowActionItem onSelect={() => navigate(path)}>
                    <HugeiconsIcon icon={FolderOpenIcon} data-icon="inline-start" />
                    Open
                  </RowActionItem>
                  <RowActionItem onSelect={() => navigate(path, { tab: 'storage' })}>
                    <HugeiconsIcon icon={HardDriveIcon} data-icon="inline-start" />
                    Storage
                  </RowActionItem>
                  <RowActionItem onSelect={() => navigate(path, { tab: 'settings' })}>
                    <HugeiconsIcon icon={Settings01Icon} data-icon="inline-start" />
                    Settings
                  </RowActionItem>
                </RowActionsMenu>
              </Table.Cell>
            </Table.Row>
          {/each}
        </Table.Body>
      </Table.Root>
    </DataTableFrame>
  {/if}
</div>

{#if createOpen}
  <CreateBucketDialog onClose={() => (createOpen = false)} />
{/if}
