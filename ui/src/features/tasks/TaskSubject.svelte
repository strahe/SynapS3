<script lang="ts">
  import type { Snippet } from 'svelte'
  import type { TaskItem } from '@/api/client'
  import { isTaskSubjectType, taskSubjectLabel, taskSystemDescription } from '@/lib/tasks'
  import * as Popover from '$lib/components/ui/popover/index.js'
  import * as Tooltip from '$lib/components/ui/tooltip/index.js'
  import SubjectSession from './SubjectSession.svelte'

  let { task }: { task: TaskItem } = $props()

  const label = $derived(taskSubjectLabel(task))
  const subject = $derived(
    task.subject_key && task.subject_type && isTaskSubjectType(task.subject_type)
      ? { type: task.subject_type, key: task.subject_key }
      : undefined
  )
  let overlay = $state<'tooltip' | 'popover' | null>(null)
  let trigger = $state<HTMLButtonElement | null>(null)
  let panel = $state<HTMLDivElement | null>(null)
  let openedOnPress = false

  function toggleTooltip(open: boolean) {
    if (overlay === 'popover') return
    overlay = open ? 'tooltip' : null
  }

  function togglePopover(open: boolean) {
    overlay = open ? 'popover' : null
  }

  function handlePress(event: PointerEvent) {
    openedOnPress = event.button === 0 && overlay === 'tooltip'
    if (openedOnPress) overlay = 'popover'
  }

  function handleClick(event: MouseEvent) {
    if (event.detail > 0 && openedOnPress) event.preventDefault()
    openedOnPress = false
  }

  function handleFocusOut(event: FocusEvent) {
    const next = event.relatedTarget
    if (next instanceof Node && (trigger?.contains(next) || panel?.contains(next))) return
    if (overlay === 'popover') overlay = null
  }
</script>

{#snippet surface(content: Snippet)}
  {#if overlay === 'tooltip'}
    <Tooltip.Content role="tooltip" class="max-w-[min(24rem,calc(100vw-2rem))]"> {@render content()} </Tooltip.Content>
  {:else if overlay === 'popover'}
    <Popover.Content
      bind:ref={panel}
      aria-label={label}
      trapFocus={false}
      class="w-80 max-w-[calc(100vw-2rem)]"
      onfocusout={handleFocusOut}
      onOpenAutoFocus={(event) => {
        if (subject?.type !== 'storage_commit_request') event.preventDefault()
      }}
      onCloseAutoFocus={(event) => event.preventDefault()}
      onEscapeKeydown={() => trigger?.focus({ preventScroll: true })}
    >
      {@render content()}
    </Popover.Content>
  {/if}
{/snippet}

{#snippet systemDescription()}
  <p>{taskSystemDescription(task.type)}</p>
{/snippet}

{#if subject || task.subject_type === 'system'}
  <Tooltip.Provider delayDuration={200} skipDelayDuration={0}>
    <Tooltip.Root bind:open={() => overlay === 'tooltip', toggleTooltip}>
      <Popover.Root bind:open={() => overlay === 'popover', togglePopover}>
        <Popover.Trigger
          bind:ref={trigger}
          onpointerdown={handlePress}
          onpointercancel={() => (openedOnPress = false)}
          onclick={handleClick}
          onfocusout={handleFocusOut}
        >
          {#snippet child({ props })}
            <Tooltip.Trigger
              {...props}
              class="whitespace-nowrap underline decoration-dotted underline-offset-4 outline-offset-4"
            >
              {label}
            </Tooltip.Trigger>
          {/snippet}
        </Popover.Trigger>
        {#if overlay}
          {#if subject}
            <SubjectSession type={subject.type} subjectKey={subject.key} {surface} />
          {:else}
            {@render surface(systemDescription)}
          {/if}
        {/if}
      </Popover.Root>
    </Tooltip.Root>
  </Tooltip.Provider>
{:else}
  <span>{label}</span>
{/if}
