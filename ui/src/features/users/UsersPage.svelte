<script lang="ts">
  import { Add01Icon, Delete02Icon, Edit02Icon, Key01Icon, RotateCwIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { createQuery, useMutationState, useQueryClient } from '@tanstack/svelte-query'
  import { onDestroy } from 'svelte'
  import { toast } from 'svelte-sonner'
  import { getAdminAuthEpoch, type S3User } from '@/api/client'
  import { s3UserOwnsBucketsMessage } from '@/api/errors'
  import SettingsValueField from '@/features/settings/SettingsValueField.svelte'
  import { errorMessage } from '@/lib/errors'
  import { s3UserLabel, s3UserRoleLabel } from '@/lib/s3-owner'
  import { mutations, queries } from '@/queries'
  import Banner from '$lib/components/app/Banner.svelte'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import DangerActionAlertDialog from '$lib/components/app/DangerActionAlertDialog.svelte'
  import DataTableFrame from '$lib/components/app/DataTableFrame.svelte'
  import EmptyState from '$lib/components/app/EmptyState.svelte'
  import PageError from '$lib/components/app/PageError.svelte'
  import PageHeader from '$lib/components/app/PageHeader.svelte'
  import RefreshButton from '$lib/components/app/RefreshButton.svelte'
  import RowActionItem from '$lib/components/app/RowActionItem.svelte'
  import RowActionsMenu from '$lib/components/app/RowActionsMenu.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import TableSkeleton from '$lib/components/app/TableSkeleton.svelte'
  import { rowClick, tableHeaderRowClassName } from '$lib/components/app/table'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Dialog from '$lib/components/ui/dialog/index.js'
  import * as DropdownMenu from '$lib/components/ui/dropdown-menu/index.js'
  import * as Table from '$lib/components/ui/table/index.js'
  import { getUserCredentials } from './credentials.svelte'
  import UserDialog from './UserDialog.svelte'

  const client = useQueryClient()
  const settings = createQuery(() => queries.settings())
  const available = $derived(settings.data?.s3_users.available ?? true)
  const users = createQuery(() => queries.s3Users(available))
  const credentials = getUserCredentials()
  const rotation = $derived(credentials.rotation)
  const remove = mutations.deleteS3User()
  const deleting = useMutationState({
    filters: { mutationKey: ['deleteS3User'], status: 'pending' },
    select: (mutation) => mutation.state.variables,
  })

  let editor = $state.raw<{ user?: S3User } | null>(null)
  let deleteTarget = $state.raw<S3User | null>(null)
  let deleteError = $state<string>()

  onDestroy(() => {
    if (!credentials.rotation?.pending) credentials.rotation = null
    credentials.result = null
    deleteTarget = null
  })

  function openCreate() {
    if (credentials.creating) return
    credentials.create.reset()
    editor = {}
  }

  function rotateSecret() {
    if (!rotation || rotation.pending) return
    const { user } = rotation
    credentials.rotation = { user, pending: true }
    credentials.rotate.mutate(user.access_key, {
      onSettled: (next, error) => {
        credentials.rotate.reset()
        if (!next) {
          credentials.rotation = { user, pending: false, error: errorMessage(error, 'Could not rotate S3 secret') }
          return
        }
        credentials.rotation = null
        credentials.result = next
      },
    })
  }

  async function deleteUser() {
    const user = deleteTarget
    if (!user || user.bucket_count > 0 || deleting.includes(user.access_key)) return
    const epoch = getAdminAuthEpoch()
    deleteError = undefined
    try {
      await remove.mutateAsync(user.access_key)
      if (epoch !== getAdminAuthEpoch()) return
      toast.success(`S3 user ${s3UserLabel(user)} deleted`)
      if (deleteTarget === user) deleteTarget = null
    } catch (error) {
      if (epoch !== getAdminAuthEpoch()) return
      const description = errorMessage(error)
      if (deleteTarget === user) deleteError = description
      else toast.error(`Could not delete S3 user ${s3UserLabel(user)}`, { description })
    }
  }
</script>

<div class="flex min-w-0 flex-col gap-6 p-6">
  <PageHeader title="S3 users">
    {#snippet actions()}
      <RefreshButton
        onClick={() => client.invalidateQueries({ queryKey: ['s3Users'] })}
        refreshing={users.isFetching}
      />
      <Button size="sm" disabled={!available || credentials.creating} onclick={openCreate}>
        <HugeiconsIcon icon={Add01Icon} data-icon="inline-start" />
        Create S3 user
      </Button>
    {/snippet}
  </PageHeader>

  {#if !available}
    <Banner tone="warning">
      {settings.data?.s3_users.reason || 'S3 user management is currently unavailable.'}
    </Banner>
  {:else if users.isLoading}
    <TableSkeleton rows={3} />
  {:else if users.error}
    <PageError
      title="Could not load S3 users"
      description={errorMessage(users.error)}
      onRetry={() => users.refetch()}
      retrying={users.isFetching}
    />
  {:else if !users.data?.length}
    <EmptyState title="No S3 users yet" description="Create a user to give an S3 client its own access key.">
      {#snippet icon()}
        <HugeiconsIcon icon={Key01Icon} />
      {/snippet}
      {#snippet action()}
        <Button size="sm" variant="outline" disabled={credentials.creating} onclick={openCreate}>
          <HugeiconsIcon icon={Add01Icon} data-icon="inline-start" />
          Create S3 user
        </Button>
      {/snippet}
    </EmptyState>
  {:else}
    <DataTableFrame>
      <Table.Root class="min-w-[40rem]">
        <Table.Header>
          <Table.Row class={tableHeaderRowClassName}>
            <Table.Head class="px-4">User</Table.Head>
            <Table.Head class="w-36 px-4">Role</Table.Head>
            <Table.Head class="w-28 px-4 text-right">Buckets</Table.Head>
            <Table.Head class="w-16 px-4 text-right"><span class="sr-only">Actions</span></Table.Head>
          </Table.Row>
        </Table.Header>
        <Table.Body>
          {#each users.data as user (user.access_key)}
            {const label = $derived(s3UserLabel(user))}
            <Table.Row class="cursor-pointer" onclick={rowClick(() => (editor = { user }))}>
              <Table.Cell class="max-w-0 px-4">
                <CopyableValue
                  label="Access key"
                  value={user.access_key}
                  displayValue={label}
                  maxLength={label.length}
                />
              </Table.Cell>
              <Table.Cell class="px-4">
                <StatusBadge tone="neutral">{s3UserRoleLabel(user.role)}</StatusBadge>
              </Table.Cell>
              <Table.Cell class="px-4 text-right tabular-nums">{user.bucket_count}</Table.Cell>
              <Table.Cell class="px-4 text-right">
                <RowActionsMenu {label}>
                  <RowActionItem onSelect={() => (editor = { user })}>
                    <HugeiconsIcon icon={Edit02Icon} data-icon="inline-start" />
                    Edit
                  </RowActionItem>
                  <RowActionItem
                    disabled={credentials.creating}
                    onSelect={() => {
                      if (rotation || credentials.result) return
                      credentials.rotation = { user, pending: false }
                    }}
                  >
                    <HugeiconsIcon icon={RotateCwIcon} data-icon="inline-start" />
                    Rotate secret
                  </RowActionItem>
                  <DropdownMenu.Separator />
                  <RowActionItem
                    variant="destructive"
                    disabled={deleting.includes(user.access_key)}
                    disabledReason={user.bucket_count > 0 ? s3UserOwnsBucketsMessage : undefined}
                    onSelect={() => {
                      deleteError = undefined
                      deleteTarget = user
                    }}
                  >
                    <HugeiconsIcon icon={Delete02Icon} data-icon="inline-start" />
                    Delete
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

{#if editor}
  <UserDialog user={editor.user} onClose={() => (editor = null)} />
{/if}

<DangerActionAlertDialog
  open={Boolean(rotation)}
  onOpenChange={(open) => {
    if (!open && !rotation?.pending) credentials.rotation = null
  }}
  title="Rotate S3 secret"
  description={rotation
    ? `Rotate the secret for ${s3UserLabel(rotation.user)}. Existing clients using the old secret will fail immediately. The new secret is shown once.`
    : ''}
  confirmLabel="Rotate secret"
  pending={rotation?.pending}
  error={rotation?.error}
  onConfirm={rotateSecret}
/>
<DangerActionAlertDialog
  open={Boolean(deleteTarget)}
  onOpenChange={(open) => {
    if (!open) deleteTarget = null
  }}
  title="Delete S3 user"
  description={deleteTarget
    ? `Delete ${s3UserLabel(deleteTarget)}. Existing requests signed with this key will fail.`
    : ''}
  confirmLabel="Delete user"
  allowPendingClose
  pending={deleting.includes(deleteTarget?.access_key)}
  error={deleteError}
  onConfirm={deleteUser}
/>
<Dialog.Root
  open={Boolean(credentials.result)}
  onOpenChange={(open) => {
    if (!open) credentials.result = null
  }}
>
  <Dialog.Content>
    <Dialog.Header>
      <Dialog.Title>S3 credentials generated</Dialog.Title>
      <Dialog.Description>These credentials are shown once.</Dialog.Description>
    </Dialog.Header>
    {#if credentials.result}
      <div class="flex min-w-0 flex-col gap-3">
        {#if credentials.result.role}
          <SettingsValueField label="Role" value={s3UserRoleLabel(credentials.result.role)} />
        {/if}
        <SettingsValueField label="Access key" value={credentials.result.access_key} copy mono />
        <SettingsValueField label="Secret key" value={credentials.result.secret_key} copy mono />
      </div>
    {/if}
    <Dialog.Footer>
      <Button type="button" onclick={() => (credentials.result = null)}>Close</Button>
    </Dialog.Footer>
  </Dialog.Content>
</Dialog.Root>
