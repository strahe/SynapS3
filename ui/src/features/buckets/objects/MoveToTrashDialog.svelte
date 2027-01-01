<script lang="ts">
  import { onDestroy } from 'svelte'
  import { toast } from 'svelte-sonner'
  import { getAdminAuthEpoch, type ObjectItem } from '@/api/client'
  import { errorMessage } from '@/lib/errors'
  import { formatBytes } from '@/lib/utils'
  import { mutations } from '@/queries'
  import DangerActionAlertDialog from '$lib/components/app/DangerActionAlertDialog.svelte'
  import ReviewDetails from '$lib/components/app/ReviewDetails.svelte'

  let { bucketName, object, close }: { bucketName: string; object: ObjectItem; close: () => void } = $props()

  const remove = mutations.deleteBucketObject()
  let pending = $state(false)
  let mounted = true
  onDestroy(() => {
    mounted = false
  })

  async function confirm() {
    if (pending) return
    pending = true
    const key = object.key
    const epoch = getAdminAuthEpoch()
    try {
      await remove.mutateAsync({ name: bucketName, key })
      if (getAdminAuthEpoch() !== epoch) return
      toast.success(key + ' moved to Trash')
      if (mounted) close()
    } catch (error) {
      if (!mounted && getAdminAuthEpoch() === epoch) {
        toast.error('Could not delete ' + key, { description: errorMessage(error) })
      }
    } finally {
      pending = false
    }
  }
</script>

<DangerActionAlertDialog
  open
  onOpenChange={(open) => {
    if (!open && !pending) close()
  }}
  title="Delete object"
  description="This moves the object to Trash. Its data is kept so you can restore it later."
  confirmLabel="Delete object"
  {pending}
  error={remove.error && errorMessage(remove.error)}
  onConfirm={confirm}
>
  <ReviewDetails
    rows={[
      { id: 'key', label: 'Object', value: object.key, copyable: true, maxLength: 36 },
      { id: 'size', label: 'Size', value: formatBytes(object.size) },
    ]}
  />
</DangerActionAlertDialog>
