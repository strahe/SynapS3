<script lang="ts">
  import type { TaskItem } from '@/api/client'
  import { storageConfirmationAttentionView } from '@/lib/storage-confirmation-attention'
  import { taskDetailsView } from '@/lib/tasks'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import RemovalBatchDetails, { removalAttentionLabel } from './RemovalBatchDetails.svelte'
  import RetryWarning from './RetryWarning.svelte'
  import StorageConfirmationDetails from './StorageConfirmationDetails.svelte'

  let { task }: { task: TaskItem } = $props()

  const message = $derived(taskDetailsView(task))
  const warning = $derived(task.retryable && task.retry_task_id != null && task.retry_warning)
  const confirmation = $derived(task.storage_confirmation)
</script>

<div class="flex flex-col gap-1">
  {#if message.value}
    <CopyableValue value={message.value} label={message.label} maxLength={80} />
  {:else if !confirmation && !warning && !task.removal_batch}
    <span class="text-muted-foreground">—</span>
  {/if}
  {#if warning}
    <RetryWarning id={`retry-warning-${task.id}`} message={warning} />
  {/if}
  {#if confirmation}
    {const attention = $derived(storageConfirmationAttentionView(confirmation.reason_code))}
    {#if attention.label !== message.value}
      <span class="text-status-warning">{attention.label}</span>
    {/if}
    {#if confirmation.submit_error}
      <CopyableValue value={confirmation.submit_error} label="Provider response" maxLength={80} />
    {/if}
    <details>
      <summary class="cursor-pointer text-muted-foreground">Batch details</summary>
      <div class="mt-2">
        <StorageConfirmationDetails {confirmation} />
      </div>
    </details>
  {/if}
  {#if task.removal_batch}
    {#if task.removal_batch.attention_code}
      <span class="text-status-warning">{removalAttentionLabel(task.removal_batch.attention_code)}</span>
    {/if}
    <details>
      <summary class="cursor-pointer text-muted-foreground">Removal details</summary>
      <div class="mt-2">
        <RemovalBatchDetails batch={task.removal_batch} />
      </div>
    </details>
  {/if}
  {#if message.lastError}
    <details>
      <summary class="cursor-pointer text-muted-foreground">Last error</summary>
      <div class="mt-2">
        <CopyableValue value={message.lastError} label="Last error" maxLength={80} />
      </div>
    </details>
  {/if}
</div>
