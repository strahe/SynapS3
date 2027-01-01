<script lang="ts">
  import { Delete02Icon, Download01Icon, FingerPrintIcon, Folder01Icon, HistoryIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { type MutationState, useMutationState } from '@tanstack/svelte-query'
  import { api, type ObjectFolderItem, type ObjectItem } from '@/api/client'
  import { formatBytes } from '@/lib/utils'
  import type { ObjectTarget } from '@/queries'
  import DataTableFrame from '$lib/components/app/DataTableFrame.svelte'
  import RelativeTime from '$lib/components/app/RelativeTime.svelte'
  import RowActionItem from '$lib/components/app/RowActionItem.svelte'
  import RowActionsMenu from '$lib/components/app/RowActionsMenu.svelte'
  import { rowClick, tableHeaderRowClassName } from '$lib/components/app/table'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as DropdownMenu from '$lib/components/ui/dropdown-menu/index.js'
  import * as Table from '$lib/components/ui/table/index.js'
  import LocationBadges from './LocationBadges.svelte'
  import MoveToTrashDialog from './MoveToTrashDialog.svelte'
  import ObjectName from './ObjectName.svelte'
  import ObjectProvenanceDialog from './ObjectProvenanceDialog.svelte'
  import ObjectStatusIcon from './ObjectStatusIcon.svelte'

  let {
    bucketName,
    prefix,
    folders,
    files,
    browse,
    showVersions,
  }: {
    bucketName: string
    prefix: string
    folders: ObjectFolderItem[]
    files: ObjectItem[]
    browse: (prefix: string) => void
    showVersions: (key: string) => void
  } = $props()

  const pending = useMutationState<MutationState<unknown, Error, ObjectTarget>>({
    filters: { mutationKey: ['deleteBucketObject'], status: 'pending' },
  })
  let provenance = $state.raw<ObjectItem>()

  function isDeleting(key: string) {
    return pending.some(({ variables }) => variables?.name === bucketName && variables.key === key)
  }
</script>

<DataTableFrame>
  <Table.Root class="min-w-[780px]">
    <Table.Header>
      <Table.Row class={tableHeaderRowClassName}>
        <Table.Head class="w-[38%] px-4">Name</Table.Head>
        <Table.Head class="w-[10%] px-4 text-right">Size</Table.Head>
        <Table.Head class="w-[16%] px-4">Location</Table.Head>
        <Table.Head class="w-[18%] px-4">Type</Table.Head>
        <Table.Head class="w-[12%] px-4">Updated</Table.Head>
        <Table.Head class="w-[6%] px-4 text-right"><span class="sr-only">Actions</span></Table.Head>
      </Table.Row>
    </Table.Header>
    <Table.Body>
      {#each folders as folder (folder.prefix)}
        <Table.Row class="cursor-pointer" onclick={rowClick(() => browse(folder.prefix))}>
          <Table.Cell class="px-4">
            <Button variant="link" class="h-auto max-w-full p-0" onclick={() => browse(folder.prefix)}>
              <HugeiconsIcon icon={Folder01Icon} data-icon="inline-start" class="text-status-info" />
              <span class="truncate">{folder.name}</span>
            </Button>
          </Table.Cell>
          <Table.Cell class="px-4 text-right">—</Table.Cell>
          <Table.Cell class="px-4">—</Table.Cell>
          <Table.Cell class="px-4">Folder</Table.Cell>
          <Table.Cell class="px-4">—</Table.Cell>
          <Table.Cell class="px-4" />
        </Table.Row>
      {/each}
      {#each files as object (object.id + ':' + object.current_version_id)}
        <!-- biome-ignore lint/style/useConst: Event handlers reassign this state. -->
        {let deleting = $state(false)}
        <Table.Row class="cursor-pointer" onclick={rowClick(() => showVersions(object.key))}>
          <Table.Cell class="px-4">
            <ObjectName objectKey={object.key} {prefix}>
              <ObjectStatusIcon
                {bucketName}
                versionID={object.current_version_id}
                state={object.state}
                status={object.status}
                progress={object.progress}
              />
            </ObjectName>
          </Table.Cell>
          <Table.Cell class="px-4 text-right tabular-nums">{formatBytes(object.size)}</Table.Cell>
          <Table.Cell class="px-4"><LocationBadges location={object.location} /></Table.Cell>
          <Table.Cell class="px-4">
            <span class="block max-w-48 truncate text-muted-foreground" title={object.content_type}>
              {object.content_type || '—'}
            </span>
          </Table.Cell>
          <Table.Cell class="px-4"><RelativeTime value={object.updated_at} /></Table.Cell>
          <Table.Cell class="px-4 text-right">
            <RowActionsMenu label={object.key}>
              <RowActionItem href={api.getObjectDownloadUrl(bucketName, object.key)} aria-label="Download {object.key}">
                <HugeiconsIcon icon={Download01Icon} data-icon="inline-start" /> Download
              </RowActionItem>
              <RowActionItem onSelect={() => showVersions(object.key)}>
                <HugeiconsIcon icon={HistoryIcon} data-icon="inline-start" /> Versions
              </RowActionItem>
              <RowActionItem onSelect={() => (provenance = object)}>
                <HugeiconsIcon icon={FingerPrintIcon} data-icon="inline-start" /> Provenance
              </RowActionItem>
              <DropdownMenu.Separator />
              <RowActionItem variant="destructive" disabled={isDeleting(object.key)} onSelect={() => (deleting = true)}>
                <HugeiconsIcon icon={Delete02Icon} data-icon="inline-start" /> Delete
              </RowActionItem>
            </RowActionsMenu>
            {#if deleting}
              <MoveToTrashDialog {bucketName} {object} close={() => (deleting = false)} />
            {/if}
          </Table.Cell>
        </Table.Row>
      {/each}
    </Table.Body>
  </Table.Root>
</DataTableFrame>

<ObjectProvenanceDialog
  {bucketName}
  objectKey={provenance?.key ?? ''}
  versionID={provenance?.current_version_id ?? ''}
  open={Boolean(provenance)}
  onOpenChange={(open) => {
    if (!open) provenance = undefined
  }}
/>
