<script lang="ts">
  import { Tick02Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import type { TaskItem } from '@/api/client'
  import { taskStatusTone } from '@/lib/status'
  import { type PendingTaskAction, taskTook } from '@/lib/tasks'
  import { enumLabel } from '@/lib/utils'
  import DataTableFrame from '$lib/components/app/DataTableFrame.svelte'
  import RelativeTime from '$lib/components/app/RelativeTime.svelte'
  import RowDetailsButton from '$lib/components/app/RowDetailsButton.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import { rowClick, tableHeaderRowClassName } from '$lib/components/app/table'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Popover from '$lib/components/ui/popover/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'
  import * as Table from '$lib/components/ui/table/index.js'
  import * as Tooltip from '$lib/components/ui/tooltip/index.js'
  import RetryButton from './RetryButton.svelte'
  import TaskRowDetails from './TaskRowDetails.svelte'
  import TaskSubject from './TaskSubject.svelte'

  let {
    tasks,
    pendingAction,
    onOpen,
    onRetry,
    onAcknowledge,
  }: {
    tasks: TaskItem[]
    pendingAction: PendingTaskAction
    onOpen: (id: number) => void
    onRetry: (id: number) => void
    onAcknowledge: (id: number) => void
  } = $props()

  function retriesLabel(task: TaskItem) {
    if (task.max_attempts != null) return `${task.retry_count}/${task.max_attempts - 1} retries`
    return task.retry_count === 1 ? '1 retry' : `${task.retry_count} retries`
  }

  function lifecycle(task: TaskItem) {
    return [
      ['Created', task.created_at],
      [task.type === 'storage_store' ? 'Upload started' : 'Started', task.started_at],
      ['Finished', task.finished_at],
      [
        'Next attempt',
        task.status === 'pending' && Date.parse(task.available_at) > Date.now() ? task.available_at : undefined,
      ],
    ] as const
  }
</script>

{#snippet createdTime(task: TaskItem)}
  <Tooltip.Root>
    <Tooltip.Trigger>
      {#snippet child({ props })}
        <span {...props} class="whitespace-nowrap"><RelativeTime value={task.created_at} /></span>
      {/snippet}
    </Tooltip.Trigger>
    <Tooltip.Content role="tooltip">
      <dl class="grid grid-cols-[auto_auto] gap-x-3 gap-y-0.5">
        {#each lifecycle(task) as [label, time] (label)}
          {#if time}
            <dt>{label}</dt>
            <dd>{new Date(time).toLocaleString()}</dd>
          {/if}
        {/each}
      </dl>
    </Tooltip.Content>
  </Tooltip.Root>
{/snippet}

<DataTableFrame>
  <Table.Root class="min-w-[960px]">
    <Table.Header>
      <Table.Row class={tableHeaderRowClassName}>
        <Table.Head class="w-20 px-4">ID</Table.Head>
        <Table.Head class="px-4">Operation</Table.Head>
        <Table.Head class="px-4">Status</Table.Head>
        <Table.Head class="px-4">Subject</Table.Head>
        <Table.Head class="w-28 px-4">Created</Table.Head>
        <Table.Head class="w-20 px-4">
          <Tooltip.Root>
            <Tooltip.Trigger class="cursor-help underline decoration-dotted underline-offset-4">
              Duration
            </Tooltip.Trigger>
            <Tooltip.Content role="tooltip" class="max-w-72">
              Time from start to finish, including later waits, retries, and recovery.
            </Tooltip.Content>
          </Tooltip.Root>
        </Table.Head>
        <Table.Head class="min-w-64 px-4">Details</Table.Head>
        <Table.Head class="px-4 text-right"><span class="sr-only">Actions</span></Table.Head>
      </Table.Row>
    </Table.Header>
    <Table.Body>
      {#each tasks as task (task.id)}
        {const status = $derived(task.presentation_status ?? task.status)}
        <Table.Row class="cursor-pointer" onclick={rowClick(() => onOpen(task.id))}>
          <Table.Cell class="px-4"><span class="font-mono tabular-nums">{task.id}</span></Table.Cell>
          <Table.Cell class="min-w-28 px-4 whitespace-normal">{task.operation}</Table.Cell>
          <Table.Cell class="px-4">
            <div class="flex flex-wrap items-center gap-x-2 gap-y-1">
              <StatusBadge tone={taskStatusTone(status)}>{enumLabel(status)}</StatusBadge>
              {#if task.acknowledged_at}
                <span class="text-muted-foreground">Acknowledged</span>
              {/if}
              {#if task.retry_count > 0}
                <Popover.Root>
                  <Popover.Trigger class="underline decoration-dotted underline-offset-4 outline-offset-4">
                    {retriesLabel(task)}
                  </Popover.Trigger>
                  <Popover.Content aria-label="Retry count" side="top" class="w-max max-w-72">
                    {task.max_attempts == null ? 'Scheduled retries' : 'Scheduled retries / current limit'}
                  </Popover.Content>
                </Popover.Root>
              {/if}
            </div>
          </Table.Cell>
          <Table.Cell class="px-4"><TaskSubject {task} /></Table.Cell>
          <Table.Cell class="px-4">{@render createdTime(task)}</Table.Cell>
          <Table.Cell class="w-20 px-4 tabular-nums">{taskTook(task)}</Table.Cell>
          <Table.Cell class="w-[30%] max-w-0 px-4 whitespace-normal"><TaskRowDetails {task} /></Table.Cell>
          <Table.Cell class="px-4">
            <div class="flex items-center justify-end gap-2">
              {#if task.retryable || task.acknowledgeable}
                <div class="flex flex-wrap justify-end gap-1">
                  {#if task.retryable}
                    <RetryButton
                      taskID={task.retry_task_id}
                      describedBy={task.retry_warning ? `retry-warning-${task.id}` : undefined}
                      {onRetry}
                    />
                  {/if}
                  {#if task.acknowledgeable}
                    {const pending = $derived(pendingAction(task.id))}
                    <Button
                      variant="ghost"
                      size="sm"
                      disabled={pending !== undefined}
                      onclick={() => onAcknowledge(task.id)}
                    >
                      {#if pending === 'acknowledge'}
                        <Spinner data-icon="inline-start" aria-hidden="true" />
                      {:else}
                        <HugeiconsIcon icon={Tick02Icon} data-icon="inline-start" aria-hidden="true" />
                      {/if}
                      Acknowledge
                    </Button>
                  {/if}
                </div>
              {/if}
              <RowDetailsButton label={`task ${task.id}`} onClick={() => onOpen(task.id)} />
            </div>
          </Table.Cell>
        </Table.Row>
      {/each}
    </Table.Body>
  </Table.Root>
</DataTableFrame>
