<script lang="ts">
  import { CheckListIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { createMutation, createQuery, useQueryClient } from '@tanstack/svelte-query'
  import { toast } from 'svelte-sonner'
  import { api, getAdminAuthEpoch, type TaskScope } from '@/api/client'
  import { navigate, route } from '@/app/router.svelte'
  import { errorMessage } from '@/lib/errors'
  import { refreshAfterEvent } from '@/lib/event-refresh'
  import { taskOperationLabels, taskRetryErrorMessage, taskStatusesForScope } from '@/lib/tasks'
  import { enumLabel } from '@/lib/utils'
  import { mutations, queries } from '@/queries'
  import CursorPagination from '$lib/components/app/CursorPagination.svelte'
  import EmptyState from '$lib/components/app/EmptyState.svelte'
  import PageError from '$lib/components/app/PageError.svelte'
  import PageHeader from '$lib/components/app/PageHeader.svelte'
  import RefreshButton from '$lib/components/app/RefreshButton.svelte'
  import TableSkeleton from '$lib/components/app/TableSkeleton.svelte'
  import { Label } from '$lib/components/ui/label/index.js'
  import * as Select from '$lib/components/ui/select/index.js'
  import * as Tabs from '$lib/components/ui/tabs/index.js'
  import AcknowledgeAll from './AcknowledgeAll.svelte'
  import { usePendingTaskAction } from './pending-action'
  import TaskDetailsSheet from './TaskDetailsSheet.svelte'
  import TaskTable from './TaskTable.svelte'

  const operations = [
    { value: 'all', label: 'All operations' },
    ...Object.entries(taskOperationLabels).map(([value, label]) => ({ value, label })),
  ]
  const scope = $derived<TaskScope>(route.search.scope === 'history' ? 'history' : 'work')
  const statuses = $derived([
    { value: 'all', label: 'All statuses' },
    ...taskStatusesForScope(scope).map((value) => ({ value, label: enumLabel(value) })),
  ])
  const type = $derived(operations.find((item) => item.value === route.search.type)?.value ?? 'all')
  const status = $derived(statuses.find((item) => item.value === route.search.status)?.value ?? 'all')
  let page = $derived({ scope, type, status, cursors: [] as number[] })
  let detailTaskID = $state<number | null>(null)
  const queryClient = useQueryClient()
  const tasks = createQuery(() =>
    queries.tasks(
      page.scope,
      page.type === 'all' ? '' : page.type,
      page.status === 'all' ? '' : page.status,
      20,
      page.cursors.at(-1)
    )
  )
  const retry = mutations.retryTask()
  const pendingAction = usePendingTaskAction()
  const acknowledge = createMutation(() => ({
    mutationKey: ['acknowledgeTask'],
    mutationFn: api.acknowledgeTask,
    onSuccess: (_, id) => {
      toast.success(`Task ${id} acknowledged`)
      refreshTasks()
    },
    onError: (error, id) => {
      toast.error(`Could not acknowledge task ${id}`, { description: errorMessage(error) })
    },
  }))

  function refreshTasks() {
    refreshAfterEvent(queryClient, ['tasks'])
  }

  async function retryTask(id: number) {
    if (pendingAction(id)) return
    const epoch = getAdminAuthEpoch()
    try {
      await retry.mutateAsync(id)
      if (epoch === getAdminAuthEpoch()) toast.success(`Retry started for task ${id}`)
    } catch (error) {
      if (epoch === getAdminAuthEpoch()) {
        toast.error(`Could not retry task ${id}`, { description: taskRetryErrorMessage(error) })
      }
    }
  }

  function acknowledgeTask(id: number) {
    if (!pendingAction(id)) acknowledge.mutate(id)
  }

  function setFilters(nextType: string, nextStatus: string, nextScope: TaskScope = scope) {
    navigate(
      '/tasks',
      {
        scope: nextScope,
        type: nextType === 'all' ? undefined : nextType,
        status: nextStatus === 'all' ? undefined : nextStatus,
      },
      { replace: true }
    )
  }
</script>

{#snippet filter(
  id: string,
  label: string,
  items: { value: string; label: string }[],
  value: string,
  onValueChange: (next: string) => void,
  width: string
)}
  <div class="flex items-center gap-2">
    <Label for={id}>{label}</Label>
    <Select.Root type="single" {items} {value} {onValueChange}>
      <Select.Trigger {id} class={width}><Select.Value /></Select.Trigger>
      <Select.Content>
        <Select.Group>
          {#each items as item (item.value)}
            <Select.Item value={item.value} label={item.label} />
          {/each}
        </Select.Group>
      </Select.Content>
    </Select.Root>
  </div>
{/snippet}

<section class="flex flex-col gap-6 p-6">
  <PageHeader title="Tasks">
    {#snippet actions()}
      <RefreshButton onClick={() => tasks.refetch()} refreshing={tasks.isFetching} />
      {#if scope === 'work' && status === 'failed'}
        {#key type}
          <AcknowledgeAll
            type={type === 'all' ? undefined : type}
            disabled={!tasks.data?.tasks.length}
            onSuccess={refreshTasks}
          />
        {/key}
      {/if}
    {/snippet}
  </PageHeader>

  <Tabs.Root
    value={scope}
    onValueChange={(next) => setFilters(type, 'all', next === 'history' ? 'history' : 'work')}
    class="gap-6"
  >
    <div class="flex flex-col gap-3 lg:flex-row lg:items-center lg:justify-between">
      <Tabs.List aria-label="Tasks" class="max-w-full justify-start overflow-x-auto">
        <Tabs.Trigger value="work">Open</Tabs.Trigger>
        <Tabs.Trigger value="history">Closed</Tabs.Trigger>
      </Tabs.List>
      <div class="flex flex-wrap items-center gap-x-4 gap-y-2">
        {@render filter(
          'task-operation-filter',
          'Operation',
          operations,
          type,
          (next) => setFilters(next, status),
          'w-52'
        )}
        {@render filter('task-status-filter', 'Status', statuses, status, (next) => setFilters(type, next), 'w-40')}
      </div>
    </div>
    <Tabs.Content value={scope} class="flex min-w-0 flex-col gap-6">
      {#if tasks.isError}
        <PageError
          title="Could not load tasks"
          description={errorMessage(tasks.error)}
          onRetry={() => tasks.refetch()}
          retrying={tasks.isFetching}
        />
      {:else if !tasks.isPending && !tasks.data.tasks.length}
        <EmptyState title="No tasks found" description="Try another operation or status filter.">
          {#snippet icon()}
            <HugeiconsIcon icon={CheckListIcon} aria-hidden="true" />
          {/snippet}
        </EmptyState>
      {:else}
        {#if tasks.isPending}
          <TableSkeleton />
        {:else}
          <TaskTable
            tasks={tasks.data.tasks}
            {pendingAction}
            onOpen={(id) => (detailTaskID = id)}
            onRetry={retryTask}
            onAcknowledge={acknowledgeTask}
          />
        {/if}
        <CursorPagination
          disabled={tasks.isPending}
          hasPrevious={page.cursors.length > 0}
          hasNext={Boolean(tasks.data?.next_cursor)}
          onPrevious={() => (page = { ...page, cursors: page.cursors.slice(0, -1) })}
          onNext={() => {
            const next = tasks.data?.next_cursor
            if (next) page = { ...page, cursors: [...page.cursors, next] }
          }}
        />
      {/if}
    </Tabs.Content>
  </Tabs.Root>

  <TaskDetailsSheet
    taskID={detailTaskID}
    onOpenChange={(open) => {
      if (!open) detailTaskID = null
    }}
  />
</section>
