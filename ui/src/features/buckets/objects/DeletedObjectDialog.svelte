<script lang="ts">
  import { useQueryClient } from '@tanstack/svelte-query'
  import { onDestroy } from 'svelte'
  import { toast } from 'svelte-sonner'
  import { APIError, type DeletedObjectItem, getAdminAuthEpoch } from '@/api/client'
  import { DeleteMarkerConflictError } from '@/api/errors'
  import { errorMessage } from '@/lib/errors'
  import { retireRejectedVersion } from '@/lib/object-version-cache'
  import { formatBytes } from '@/lib/utils'
  import { mutations } from '@/queries'
  import DangerActionAlertDialog from '$lib/components/app/DangerActionAlertDialog.svelte'
  import ReviewDetails from '$lib/components/app/ReviewDetails.svelte'
  import * as Alert from '$lib/components/ui/alert/index.js'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Dialog from '$lib/components/ui/dialog/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'

  let {
    bucketName,
    object,
    action,
    busy,
    close,
  }: {
    bucketName: string
    object: DeletedObjectItem
    action: 'restore' | 'delete'
    busy: boolean
    close: () => void
  } = $props()

  const client = useQueryClient()
  const restore = mutations.restoreBucketObject()
  const remove = mutations.permanentDeleteDeletedBucketObject()
  const request = $derived(action === 'restore' ? restore : remove)
  let submitting = $state(false)
  const pending = $derived(busy || submitting)
  let pressedWhilePending = false
  let restoreTitle = $state<HTMLHeadingElement | null>(null)
  let mounted = true
  onDestroy(() => {
    mounted = false
  })

  async function confirm() {
    if (pending) return
    submitting = true
    const key = object.key
    const target = { name: bucketName, key, deleteMarkerVersionID: object.delete_marker_version_id }
    const epoch = getAdminAuthEpoch()
    const restoring = action === 'restore'
    try {
      await request.mutateAsync(target)
      if (getAdminAuthEpoch() !== epoch) return
      toast.success(key + (restoring ? ' restored' : ' permanently deleted'))
      if (mounted) close()
    } catch (error) {
      if (getAdminAuthEpoch() !== epoch) return
      const stale = error instanceof DeleteMarkerConflictError || (error instanceof APIError && error.status === 404)
      if (stale) retireRejectedVersion(client, target, target.deleteMarkerVersionID)
      else if (mounted) return
      toast.error('Could not ' + (restoring ? 'restore ' : 'permanently delete ') + key, {
        description: errorMessage(error),
      })
    } finally {
      submitting = false
    }
  }
</script>

<svelte:document onpointerdown={() => (pressedWhilePending = pending)} />

{#if action === 'restore'}
  <Dialog.Root
    bind:open={
      () => true,
      (open) => {
        if (!open && !pending) close()
      }
    }
  >
    <Dialog.Content
      showCloseButton={!pending}
      escapeKeydownBehavior={pending ? 'ignore' : 'close'}
      onInteractOutside={(event) => {
        if (pending || pressedWhilePending) event.preventDefault()
      }}
      class="max-h-[calc(100dvh-2rem)] overflow-y-auto [&>*]:min-w-0"
      onOpenAutoFocus={(event) => {
        event.preventDefault()
        restoreTitle?.focus({ preventScroll: true })
      }}
    >
      <Dialog.Header>
        <Dialog.Title bind:ref={restoreTitle} tabindex={-1} class="outline-none">Restore object</Dialog.Title>
        <Dialog.Description>Restore the latest data version and show the object again.</Dialog.Description>
      </Dialog.Header>
      <ReviewDetails
        rows={[
          { id: 'key', label: 'Object', value: object.key, copyable: true, maxLength: 36 },
          { id: 'marker', label: 'Deletion record', value: object.delete_marker_version_id, copyable: true },
          { id: 'target', label: 'Restore version', value: object.restore_version_id, copyable: true },
          { id: 'size', label: 'Size', value: formatBytes(object.restore_size) },
        ]}
      />
      {#if request.error}
        <Alert.Root variant="destructive">
          <Alert.Description>{errorMessage(request.error)}</Alert.Description>
        </Alert.Root>
      {/if}
      <Dialog.Footer>
        <Button variant="outline" onclick={close} disabled={pending}>Cancel</Button>
        <Button onclick={confirm} disabled={pending}>
          {#if pending}
            <Spinner data-icon="inline-start" />
          {/if}
          Restore
        </Button>
      </Dialog.Footer>
    </Dialog.Content>
  </Dialog.Root>
{:else}
  <DangerActionAlertDialog
    open
    onOpenChange={(open) => {
      if (!open && !pending) close()
    }}
    title="Permanently delete object"
    description="This permanently deletes this object from Trash and every version kept for restore. You cannot restore it afterward."
    confirmLabel="Permanently delete"
    {pending}
    error={request.error && errorMessage(request.error)}
    onConfirm={confirm}
  >
    <ReviewDetails
      rows={[
        { id: 'key', label: 'Object', value: object.key, copyable: true, maxLength: 36 },
        { id: 'size', label: 'Latest size', value: formatBytes(object.restore_size) },
      ]}
    />
  </DangerActionAlertDialog>
{/if}
