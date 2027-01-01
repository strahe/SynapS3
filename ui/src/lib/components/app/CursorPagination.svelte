<script lang="ts">
  import { ArrowLeft01Icon, ArrowRight01Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { type Snippet, tick } from 'svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Pagination from '$lib/components/ui/pagination/index.js'
  import { cn } from '$lib/utils'

  let {
    hasPrevious,
    hasNext,
    onPrevious,
    onNext,
    scrollTarget,
    summary,
    disabled = false,
    class: className,
  }: {
    hasPrevious: boolean
    hasNext: boolean
    onPrevious: () => void
    onNext: () => void
    scrollTarget?: HTMLElement | null
    summary?: string | Snippet
    disabled?: boolean
    class?: string
  } = $props()

  async function changePage(event: MouseEvent & { currentTarget: HTMLElement }, move: () => void) {
    const target = scrollTarget
    const section = event.currentTarget.closest<HTMLElement>('main, section, [role="dialog"]')
    move()
    await tick()
    if (target === undefined) section?.scrollIntoView({ block: 'start', inline: 'nearest' })
    else target?.scrollTo({ top: 0 })
    if (event.detail === 0 && section) {
      const focusTarget = section.querySelector<HTMLElement>('h1, h2, [role="heading"]') ?? section
      focusTarget.focus({ preventScroll: true })
    }
  }
</script>

{#if hasPrevious || hasNext}
  <div class={cn('flex flex-wrap items-center justify-between gap-2', className)}>
    <span class="text-xs text-muted-foreground">
      {#if typeof summary === 'string'}
        {summary}
      {:else}
        {@render summary?.()}
      {/if}
    </span>
    <nav aria-label="pagination">
      <Pagination.Content class="gap-2">
        <Pagination.Item>
          <Button
            variant="outline"
            size="sm"
            disabled={disabled || !hasPrevious}
            onclick={(event) => changePage(event, onPrevious)}
          >
            <HugeiconsIcon icon={ArrowLeft01Icon} strokeWidth={2} data-icon="inline-start" aria-hidden="true" />
            Previous
          </Button>
        </Pagination.Item>
        <Pagination.Item>
          <Button
            variant="outline"
            size="sm"
            disabled={disabled || !hasNext}
            onclick={(event) => changePage(event, onNext)}
          >
            Next
            <HugeiconsIcon icon={ArrowRight01Icon} strokeWidth={2} data-icon="inline-end" aria-hidden="true" />
          </Button>
        </Pagination.Item>
      </Pagination.Content>
    </nav>
  </div>
{/if}
