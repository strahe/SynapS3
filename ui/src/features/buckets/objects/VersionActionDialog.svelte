<script lang="ts">
  import { useQueryClient } from '@tanstack/svelte-query'
  import { onDestroy } from 'svelte'
  import { toast } from 'svelte-sonner'
  import { APIError, getAdminAuthEpoch, type ObjectVersionItem, objectVersionAlreadyCurrentCode } from '@/api/client'
  import { errorMessage } from '@/lib/errors'
  import { retireObjectVersion, retireRejectedVersion } from '@/lib/object-version-cache'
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
    objectKey,
    version,
    action,
    currentVersionID,
    onClose,
    onRestored,
  }: {
    bucketName: string
    objectKey: string
    version: ObjectVersionItem
    action: 'restore' | 'delete'
    currentVersionID: string
    onClose: () => void
    onRestored: (id: string) => void
  } = $props()

  const client = useQueryClient()
  const restore = mutations.restoreBucketObjectVersion()
  const remove = mutations.permanentDeleteBucketObjectVersion()
  let title = $state<HTMLHeadingElement | null>(null)
  const alreadyCurrent = $derived(
    restore.error instanceof APIError && restore.error.code === objectVersionAlreadyCurrentCode
  )
  let pending = $state(false)
  let pressedWhilePending = false
  let mounted = true
  onDestroy(() => {
    mounted = false
  })

  async function confirm() {
    if (pending || alreadyCurrent) return
    pending = true
    const epoch = getAdminAuthEpoch()
    const restoring = action === 'restore'
    const target = { name: bucketName, key: objectKey, versionID: version.version_id }
    const expectedCurrentVersionID = currentVersionID
    try {
      if (restoring) {
        const data = await restore.mutateAsync({ ...target, expectedCurrentVersionID })
        if (epoch !== getAdminAuthEpoch()) return
        toast.success('Version restored as the current version')
        onRestored(data.version_id)
      } else {
        await remove.mutateAsync(target)
        if (epoch !== getAdminAuthEpoch()) return
        toast.success('Version permanently deleted')
      }
      if (mounted) onClose()
    } catch (error) {
      if (epoch !== getAdminAuthEpoch()) return
      const missing = error instanceof APIError && error.status === 404
      const conflict =
        restoring && error instanceof APIError && error.status === 409 && error.code !== objectVersionAlreadyCurrentCode
      if (missing || conflict) {
        if (mounted) onClose()
        if (missing) retireObjectVersion(client, target)
        else retireRejectedVersion(client, target, expectedCurrentVersionID)
      } else if (mounted) return

      const operation = restoring ? 'restore' : 'permanently delete'
      toast.error('Could not ' + operation + ' version ' + target.versionID + ' of ' + target.key, {
        description: missing
          ? 'The selected version is no longer available.'
          : conflict
            ? 'The object changed. Review its current version and try again.'
            : errorMessage(error),
      })
    } finally {
      pending = false
    }
  }
</script>

<svelte:document onpointerdown={() => (pressedWhilePending = pending)} />

{#if action === 'restore'}
  <Dialog.Root
    bind:open={
      () => true,
      (open) => {
        if (!open && !pending) onClose()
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
        title?.focus({ preventScroll: true })
      }}
    >
      <Dialog.Header>
        <Dialog.Title bind:ref={title} tabindex={-1} class="outline-none">Restore as new version</Dialog.Title>
        <Dialog.Description>
          Create a new current version from this data. Existing versions and delete markers remain in history.
        </Dialog.Description>
      </Dialog.Header>
      <ReviewDetails
        rows={[
          { id: 'key', label: 'Object', value: objectKey, copyable: true, maxLength: 36 },
          { id: 'source-version', label: 'Source version', value: version.version_id, copyable: true },
          {
            id: 'current-version',
            label: 'Current version',
            value: currentVersionID,
            copyable: true,
          },
          { id: 'size', label: 'Size', value: formatBytes(version.size) },
        ]}
      />
      {#if restore.error}
        <Alert.Root variant="destructive">
          <Alert.Description>
            {#if alreadyCurrent}
              This version already matches the current object. No new version was created.
            {:else}
              {errorMessage(restore.error)}
            {/if}
          </Alert.Description>
        </Alert.Root>
      {/if}
      <Dialog.Footer>
        <Button variant="outline" onclick={onClose} disabled={pending}>Cancel</Button>
        <Button onclick={confirm} disabled={pending || alreadyCurrent}>
          {#if pending}
            <Spinner data-icon="inline-start" />
          {/if}
          Restore as new version
        </Button>
      </Dialog.Footer>
    </Dialog.Content>
  </Dialog.Root>
{:else}
  <DangerActionAlertDialog
    open
    onOpenChange={(open) => {
      if (!open && !pending) onClose()
    }}
    title="Permanently delete version"
    description="This permanently deletes this version. Storage used only by this version will be released in the background."
    confirmLabel="Permanently delete"
    {pending}
    error={remove.error && errorMessage(remove.error)}
    onConfirm={confirm}
  >
    <ReviewDetails
      rows={[
        { id: 'key', label: 'Object', value: objectKey, copyable: true, maxLength: 36 },
        { id: 'version', label: 'Version', value: version.version_id, copyable: true },
        { id: 'size', label: 'Size', value: formatBytes(version.size) },
      ]}
    />
  </DangerActionAlertDialog>
{/if}
