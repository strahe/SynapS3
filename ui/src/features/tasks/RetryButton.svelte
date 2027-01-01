<script lang="ts">
  import { RotateCcwIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { onDestroy } from 'svelte'
  import { toast } from 'svelte-sonner'
  import { getAdminAuthEpoch } from '@/api/client'
  import { taskRetryErrorMessage } from '@/lib/tasks'
  import { mutations } from '@/queries'
  import { Button } from '$lib/components/ui/button/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'
  import { usePendingTaskAction } from './pending-action'
  import RetryWarning from './RetryWarning.svelte'

  let {
    taskID,
    warning,
    describedBy,
    onRetry,
  }: {
    taskID: number | null | undefined
    warning?: string
    describedBy?: string
    onRetry?: (id: number) => void
  } = $props()

  const warningID = $props.id()
  const retry = mutations.retryTask()
  const pendingAction = usePendingTaskAction()
  const pending = $derived(pendingAction(taskID))
  let mounted = true
  onDestroy(() => {
    mounted = false
  })

  async function startRetry() {
    if (taskID == null || pending) return
    if (onRetry) return onRetry(taskID)
    const id = taskID
    const epoch = getAdminAuthEpoch()
    try {
      await retry.mutateAsync(id)
    } catch (error) {
      if (epoch !== getAdminAuthEpoch()) return
      if (mounted && retry.variables === id) {
        if (taskID === id) return
        retry.reset()
      }
      toast.error(`Could not retry task ${id}`, { description: taskRetryErrorMessage(error) })
    }
  }
</script>

{#if taskID != null}
  <div class="inline-flex max-w-full flex-col items-start gap-1">
    {#if warning}
      <RetryWarning id={warningID} message={warning} />
    {/if}
    <Button
      variant="outline"
      size="sm"
      aria-describedby={warning ? warningID : describedBy}
      disabled={pending !== undefined}
      onclick={startRetry}
    >
      {#if pending === 'retry'}
        <Spinner data-icon="inline-start" aria-hidden="true" />
      {:else}
        <HugeiconsIcon icon={RotateCcwIcon} data-icon="inline-start" aria-hidden="true" />
      {/if}
      Retry
    </Button>
    {#if retry.error && retry.variables === taskID}
      <span role="alert" class="text-xs text-destructive">{taskRetryErrorMessage(retry.error)}</span>
    {/if}
  </div>
{/if}
