<script lang="ts">
  import type { TaskDetail } from '@/api/client'
  import { taskDetailsView, taskRetryPolicyView, taskTook } from '@/lib/tasks'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import DetailField from '$lib/components/app/DetailField.svelte'
  import RelativeTime from '$lib/components/app/RelativeTime.svelte'
  import { Separator } from '$lib/components/ui/separator/index.js'
  import RemovalBatchDetails from './RemovalBatchDetails.svelte'

  let { task, policy }: TaskDetail = $props()
  const lastError = $derived(taskDetailsView(task).lastError)
</script>

{#snippet policyField(label: string, value: string)}
  <div class="flex min-w-0 flex-col gap-1 rounded-lg bg-muted/40 px-3 py-2.5">
    <dt class="text-muted-foreground">{label}</dt>
    <dd class="wrap-break-word tabular-nums">{value}</dd>
  </div>
{/snippet}

<dl class="grid grid-cols-2 gap-x-6 gap-y-4">
  <DetailField label="Created"><RelativeTime value={task.created_at} /></DetailField>
  <DetailField label="Started"><RelativeTime value={task.started_at} /></DetailField>
  <DetailField label="Finished"><RelativeTime value={task.finished_at} /></DetailField>
  <DetailField label="Duration">{taskTook(task)}</DetailField>
  <DetailField label="Scheduled retries">{task.retry_count}</DetailField>
</dl>
{#if task.removal_batch}
  <RemovalBatchDetails batch={task.removal_batch} />
{/if}
{#if policy}
  {const retry = $derived(taskRetryPolicyView(task, policy))}
  <Separator />
  <section class="flex flex-col gap-3">
    <h3 class="font-medium">Current execution policy</h3>
    <dl class="grid gap-3 sm:grid-cols-2">
      {@render policyField('Attempt limit', retry.attemptLimit)}
      {@render policyField('Scheduled retries / current limit', retry.retriesScheduled)}
      {@render policyField('Automatic retries', retry.status)}
      {#if policy.max_attempts != null && policy.max_attempts > 1}
        {@render policyField(
          'Retry delay',
          `${policy.initial_delay} × ${policy.multiplier}, up to ${policy.maximum_delay}`
        )}
        {@render policyField('Delay variation', `±${Math.round(policy.jitter * 100)}%`)}
      {/if}
      {#if policy.resend_backoff}
        {const resend = $derived(policy.resend_backoff)}
        {@render policyField(
          'Resend interval',
          `${resend.initial_delay} × ${resend.multiplier}, up to ${resend.maximum_delay}`
        )}
      {/if}
      {@render policyField(
        'Execution timeout',
        policy.invocation_timeout === '0s' ? 'Not set' : policy.invocation_timeout
      )}
      {@render policyField(
        'Result wait limit',
        policy.observation_window === '0s' ? 'Not set' : policy.observation_window
      )}
      {#if policy.observation_interval}
        {@render policyField('Observation interval', policy.observation_interval)}
      {/if}
    </dl>
    {#if retry.nextRetryAt}
      <p class="text-muted-foreground">Next retry: <RelativeTime value={retry.nextRetryAt} /></p>
    {/if}
  </section>
{/if}
{#if lastError}
  <details>
    <summary class="cursor-pointer text-muted-foreground">Last error</summary>
    <CopyableValue value={lastError} label="Last error" maxLength={150} class="mt-2" />
  </details>
{/if}
