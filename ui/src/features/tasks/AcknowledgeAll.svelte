<script lang="ts">
  import { TickDouble02Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { createMutation } from '@tanstack/svelte-query'
  import { onDestroy } from 'svelte'
  import { toast } from 'svelte-sonner'
  import { api } from '@/api/client'
  import { errorMessage } from '@/lib/errors'
  import { taskOperationLabel } from '@/lib/tasks'
  import DangerActionAlertDialog from '$lib/components/app/DangerActionAlertDialog.svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'

  let { type, disabled, onSuccess }: { type?: string; disabled: boolean; onSuccess: () => void } = $props()

  const controller = new AbortController()
  onDestroy(() => controller.abort())
  const preview = createMutation(() => ({
    mutationFn: (operation?: string) => api.previewAcknowledgeTasks({ type: operation }, controller.signal),
    onError: (error) => {
      if (!controller.signal.aborted) toast.error('Could not count failed tasks', { description: errorMessage(error) })
    },
  }))
  const acknowledge = createMutation(() => ({
    mutationFn: api.acknowledgeTasks,
    onSuccess: ({ acknowledged }) => {
      toast.success(acknowledged === 1 ? '1 failed task acknowledged' : `${acknowledged} failed tasks acknowledged`)
      preview.reset()
      onSuccess()
    },
  }))

  const count = $derived(preview.data?.count ?? 0)
  const scope = $derived(preview.variables ? ` for ${taskOperationLabel(preview.variables)}` : '')
  const description = $derived(
    count === 0
      ? `No failed tasks${scope} are left to acknowledge.`
      : `${count} failed ${count === 1 ? 'task' : 'tasks'}${scope} will move to Closed. Their results and Retry availability remain unchanged.`
  )

  function confirm() {
    if (!preview.data?.count) return
    acknowledge.mutate({ type: preview.variables, failed_before: preview.data.as_of })
  }
</script>

<Button
  variant="outline"
  size="sm"
  disabled={disabled || preview.isPending || acknowledge.isPending}
  onclick={() => {
    acknowledge.reset()
    preview.mutate(type)
  }}
>
  {#if preview.isPending}
    <Spinner data-icon="inline-start" aria-hidden="true" />
  {:else}
    <HugeiconsIcon icon={TickDouble02Icon} data-icon="inline-start" aria-hidden="true" />
  {/if}
  Acknowledge all
</Button>

<DangerActionAlertDialog
  open={preview.isSuccess}
  onOpenChange={(open) => {
    if (!open) preview.reset()
  }}
  title="Acknowledge failed tasks"
  {description}
  confirmLabel={count === 1 ? 'Acknowledge 1 task' : `Acknowledge ${count} tasks`}
  pending={acknowledge.isPending}
  allowPendingClose
  confirmDisabled={count === 0}
  error={acknowledge.error ? errorMessage(acknowledge.error) : null}
  onConfirm={confirm}
/>
