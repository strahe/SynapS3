<script lang="ts">
  import { Delete02Icon, HistoryIcon, RotateLeft01Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { type MutationState, useMutationState } from '@tanstack/svelte-query'
  import type { DeletedObjectItem } from '@/api/client'
  import { formatBytes } from '@/lib/utils'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import DataTableFrame from '$lib/components/app/DataTableFrame.svelte'
  import RelativeTime from '$lib/components/app/RelativeTime.svelte'
  import RowActionItem from '$lib/components/app/RowActionItem.svelte'
  import RowActionsMenu from '$lib/components/app/RowActionsMenu.svelte'
  import { tableHeaderRowClassName } from '$lib/components/app/table'
  import * as DropdownMenu from '$lib/components/ui/dropdown-menu/index.js'
  import * as Table from '$lib/components/ui/table/index.js'
  import DeletedObjectDialog from './DeletedObjectDialog.svelte'
  import ObjectName from './ObjectName.svelte'

  let {
    bucketName,
    prefix,
    files,
    showVersions,
  }: {
    bucketName: string
    prefix: string
    files: DeletedObjectItem[]
    showVersions: (key: string) => void
  } = $props()

  type TrashTarget = { name: string; key: string; deleteMarkerVersionID: string }
  const pending = useMutationState<MutationState<unknown, Error, TrashTarget>>({
    filters: { mutationKey: ['trash'], status: 'pending' },
  })

  function isPending(file: DeletedObjectItem) {
    return pending.some(
      ({ variables }) =>
        variables?.name === bucketName &&
        variables.key === file.key &&
        variables.deleteMarkerVersionID === file.delete_marker_version_id
    )
  }
</script>

<DataTableFrame>
  <Table.Root class="min-w-[860px]">
    <Table.Header>
      <Table.Row class={tableHeaderRowClassName}>
        <Table.Head class="w-[34%] px-4">Name</Table.Head>
        <Table.Head class="w-[22%] px-4">Restore version</Table.Head>
        <Table.Head class="w-[10%] px-4 text-right">Size</Table.Head>
        <Table.Head class="w-[16%] px-4">Type</Table.Head>
        <Table.Head class="w-[12%] px-4">Deleted</Table.Head>
        <Table.Head class="w-[6%] px-4 text-right"><span class="sr-only">Actions</span></Table.Head>
      </Table.Row>
    </Table.Header>
    <Table.Body>
      {#each files as file (file.delete_marker_version_id + ':' + file.restore_version_id)}
        <!-- biome-ignore lint/style/useConst: Event handlers reassign this state. -->
        {let action = $state<'restore' | 'delete'>()}
        {const busy = $derived(isPending(file))}
        <Table.Row>
          <Table.Cell class="px-4"><ObjectName objectKey={file.key} {prefix} /></Table.Cell>
          <Table.Cell class="overflow-hidden px-4">
            <CopyableValue label="Restore version" value={file.restore_version_id} monospace maxLength={24} />
          </Table.Cell>
          <Table.Cell class="px-4 text-right tabular-nums">{formatBytes(file.restore_size)}</Table.Cell>
          <Table.Cell class="px-4">
            <span class="block max-w-48 truncate text-muted-foreground" title={file.restore_content_type}>
              {file.restore_content_type || '—'}
            </span>
          </Table.Cell>
          <Table.Cell class="px-4"><RelativeTime value={file.deleted_at} /></Table.Cell>
          <Table.Cell class="px-4 text-right">
            <RowActionsMenu label={file.key}>
              <RowActionItem disabled={busy} onSelect={() => (action = 'restore')}>
                <HugeiconsIcon icon={RotateLeft01Icon} data-icon="inline-start" /> Restore
              </RowActionItem>
              <RowActionItem onSelect={() => showVersions(file.key)}>
                <HugeiconsIcon icon={HistoryIcon} data-icon="inline-start" /> Versions
              </RowActionItem>
              <DropdownMenu.Separator />
              <RowActionItem variant="destructive" disabled={busy} onSelect={() => (action = 'delete')}>
                <HugeiconsIcon icon={Delete02Icon} data-icon="inline-start" /> Permanently delete
              </RowActionItem>
            </RowActionsMenu>
            {#if action}
              <DeletedObjectDialog {bucketName} {busy} {action} object={file} close={() => (action = undefined)} />
            {/if}
          </Table.Cell>
        </Table.Row>
      {/each}
    </Table.Body>
  </Table.Root>
</DataTableFrame>
