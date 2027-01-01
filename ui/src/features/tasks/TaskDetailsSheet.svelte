<script lang="ts">
  import { CancelCircleIcon, Clock01Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { createQuery } from '@tanstack/svelte-query'
  import { api, type TaskItem } from '@/api/client'
  import { taskStatusTone } from '@/lib/status'
  import { taskDetailsView, taskOperationLabel, taskSubjectLabel } from '@/lib/tasks'
  import { enumLabel } from '@/lib/utils'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import CursorPagination from '$lib/components/app/CursorPagination.svelte'
  import DetailBody from '$lib/components/app/DetailBody.svelte'
  import DetailHeader from '$lib/components/app/DetailHeader.svelte'
  import RelativeTime from '$lib/components/app/RelativeTime.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import * as Alert from '$lib/components/ui/alert/index.js'
  import { Button } from '$lib/components/ui/button/index.js'
  import { Separator } from '$lib/components/ui/separator/index.js'
  import * as Sheet from '$lib/components/ui/sheet/index.js'
  import { Skeleton } from '$lib/components/ui/skeleton/index.js'
  import * as Tabs from '$lib/components/ui/tabs/index.js'
  import RetryButton from './RetryButton.svelte'
  import TaskEvents from './TaskEvents.svelte'
  import TaskOverview from './TaskOverview.svelte'

  let { taskID, onOpenChange }: { taskID: number | null; onOpenChange: (open: boolean) => void } = $props()
  let titleRef = $state<HTMLElement | null>(null)
  let viewport = $state<HTMLElement | null>(null)
  let selection = $derived(initialSelection(taskID ?? 0))
  const open = $derived(taskID !== null)
  const id = $derived(selection.id)
  const polling = $derived({ enabled: open, refetchInterval: 10_000 })
  const detail = createQuery(() => ({
    queryKey: ['task', id] as const,
    queryFn: ({ queryKey, signal }) => api.getTask(queryKey[1], signal),
    ...polling,
  }))
  const history = createQuery(() => ({
    queryKey: ['taskHistory', id, selection.history.at(-1)] as const,
    queryFn: ({ queryKey, signal }) => api.getTaskHistory(queryKey[1], queryKey[2], signal),
    ...polling,
  }))
  const events = createQuery(() => ({
    queryKey: ['taskEvents', id, selection.events.at(-1)] as const,
    queryFn: ({ queryKey, signal }) => api.getTaskEvents(queryKey[1], queryKey[2], signal),
    ...polling,
  }))
  const task = $derived(detail.data?.task)
  const message = $derived(task && taskDetailsView(task))

  function initialSelection(id: number) {
    return { id, tab: 'overview', history: [] as number[], events: [] as number[] }
  }

  function selectRound(id: number) {
    titleRef?.focus({ preventScroll: true })
    selection = initialSelection(id)
  }
</script>

{#snippet loading()}
  <div role="status" aria-label="Loading details" class="flex flex-col gap-4">
    {#each [1, 2, 3, 4] as row (row)}
      <div class="flex items-center justify-between gap-4">
        <Skeleton class="h-4 w-2/5" />
        <Skeleton class="h-4 w-1/4" />
      </div>
    {/each}
  </div>
{/snippet}

{#snippet loadError(label: string, retry: () => void)}
  <Alert.Root variant="destructive">
    <HugeiconsIcon icon={CancelCircleIcon} aria-hidden="true" />
    <Alert.Title>Could not load {label}</Alert.Title>
    <Alert.Description>
      <Button variant="outline" size="sm" onclick={retry}>Try again</Button>
    </Alert.Description>
  </Alert.Root>
{/snippet}

{#snippet taskStatus(item: TaskItem)}
  {const status = $derived(item.presentation_status ?? item.status)}
  <StatusBadge tone={taskStatusTone(status)}>{enumLabel(status)}</StatusBadge>
{/snippet}

{#snippet pagination(section: 'history' | 'events', next?: number)}
  {const cursors = $derived(selection[section])}
  <CursorPagination
    scrollTarget={viewport}
    hasPrevious={cursors.length > 0}
    hasNext={Boolean(next)}
    onPrevious={() => (selection = { ...selection, [section]: cursors.slice(0, -1) })}
    onNext={() => {
      if (next) selection = { ...selection, [section]: [...cursors, next] }
    }}
  />
{/snippet}

<Sheet.Root bind:open={() => open, onOpenChange}>
  <Sheet.Content
    side="right"
    class="data-[side=right]:w-[min(720px,calc(100vw-2rem))] data-[side=right]:sm:max-w-[720px]"
    onOpenAutoFocus={(event) => {
      event.preventDefault()
      titleRef?.focus({ preventScroll: true })
    }}
  >
    <DetailHeader
      bind:titleRef
      kind="Task"
      title={task ? taskOperationLabel(task.type) : open ? `Task ${id}` : 'Task'}
      subtitle={task ? `Task ${id}` : undefined}
    />
    <div class="flex min-h-0 flex-1 flex-col gap-4 overflow-y-auto">
      {#if detail.isPending}
        <div class="p-4">{@render loading()}</div>
      {/if}
      {#if detail.isError}
        <div class="p-4">{@render loadError('task details', () => detail.refetch())}</div>
      {/if}
      {#if task && detail.data}
        <div class="flex shrink-0 flex-col gap-4 px-4 pt-4">
          <div class="flex flex-wrap items-center justify-between gap-3">
            <div class="flex flex-wrap items-center gap-2">
              {@render taskStatus(task)}
              {#if task.acknowledged_at}
                <StatusBadge tone="neutral">Acknowledged</StatusBadge>
              {/if}
              <span class="text-muted-foreground">{taskSubjectLabel(task)}</span>
            </div>
            {#if task.retryable}
              <div class="flex max-w-full flex-col items-end gap-1">
                <RetryButton taskID={task.retry_task_id} warning={task.retry_warning} />
                <span class="text-muted-foreground">Retry starts a new task with a fresh retry allowance.</span>
              </div>
            {/if}
          </div>
          {#if task.retry_unavailable_reason}
            <p class="text-muted-foreground">{task.retry_unavailable_reason}</p>
          {/if}
          {#if message?.value}
            {const failed = $derived(task.status === 'failed')}
            <Alert.Root variant={failed ? 'destructive' : 'default'}>
              <HugeiconsIcon icon={failed ? CancelCircleIcon : Clock01Icon} aria-hidden="true" />
              <Alert.Title>{failed ? 'Failure reason' : 'Status'}</Alert.Title>
              <Alert.Description class="min-w-0">
                <CopyableValue value={message.value} label={message.label} maxLength={150} class="w-full" />
              </Alert.Description>
            </Alert.Root>
          {/if}
        </div>
        <Tabs.Root
          value={selection.tab}
          onValueChange={(tab) => (selection = { ...selection, tab })}
          class="min-h-48 flex-1 gap-0"
        >
          <Tabs.List class="mx-4 w-auto shrink-0" aria-label="Task details">
            <Tabs.Trigger value="overview">Overview</Tabs.Trigger>
            <Tabs.Trigger value="history">History</Tabs.Trigger>
            <Tabs.Trigger value="events">Events</Tabs.Trigger>
          </Tabs.List>
          {#key selection.tab}
            <Tabs.Content value={selection.tab} class="flex min-h-0 flex-col overflow-hidden">
              <DetailBody bind:viewportRef={viewport}>
                {#if selection.tab === 'overview'}
                  <TaskOverview {task} policy={detail.data.policy} />
                {:else if selection.tab === 'history'}
                  {#if history.isPending}
                    {@render loading()}
                  {/if}
                  {#if history.isError}
                    {@render loadError('history', () => history.refetch())}
                  {/if}
                  <ol>
                    {#each history.data?.tasks ?? [] as round, index (round.id)}
                      <li>
                        {#if index > 0}
                          <Separator />
                        {/if}
                        <div class="flex items-start justify-between gap-4 py-3">
                          <div class="flex min-w-0 flex-col gap-1.5">
                            <div class="flex flex-wrap items-center gap-2">
                              <Button variant="link" size="sm" onclick={() => selectRound(round.id)}>
                                Task {round.id}
                              </Button>
                              {#if round.id === id}
                                <StatusBadge tone="neutral">Current</StatusBadge>
                              {/if}
                            </div>
                            <span class="text-muted-foreground">{taskOperationLabel(round.type)}</span>
                            <RelativeTime value={round.created_at} class="text-muted-foreground" />
                          </div>
                          {@render taskStatus(round)}
                        </div>
                      </li>
                    {/each}
                  </ol>
                  {@render pagination('history', history.data?.next_cursor)}
                {:else}
                  {#if events.isPending}
                    {@render loading()}
                  {/if}
                  {#if events.isError}
                    {@render loadError('events', () => events.refetch())}
                  {/if}
                  {#if events.data}
                    <TaskEvents events={events.data.events} />
                  {/if}
                  {@render pagination('events', events.data?.next_cursor)}
                {/if}
              </DetailBody>
            </Tabs.Content>
          {/key}
        </Tabs.Root>
      {/if}
    </div>
  </Sheet.Content>
</Sheet.Root>
