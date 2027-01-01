<script lang="ts">
  import type { Snippet } from 'svelte'
  import { buildCopyableValueModel, type CopyableValueModelInput } from '@/lib/copyable-value'
  import * as Tooltip from '$lib/components/ui/tooltip/index.js'
  import { cn } from '$lib/utils'
  import CopyButton from './CopyButton.svelte'

  let {
    value,
    displayValue,
    label,
    monospace = false,
    maxLength,
    linkHref,
    external,
    children,
    class: className,
  }: CopyableValueModelInput & {
    label: string
    monospace?: boolean
    children?: Snippet
    class?: string
  } = $props()

  let open = $state(false)
  const model = $derived(buildCopyableValueModel({ value, displayValue, maxLength, linkHref, external }))
  const textClass = $derived(cn('min-w-0 truncate', monospace && 'font-mono text-xs'))
</script>

<span class={cn('inline-flex max-w-full min-w-0 items-center gap-1.5', className)}>
  <Tooltip.Root bind:open delayDuration={200}>
    <Tooltip.Trigger>
      {#snippet child({ props })}
        {#if children}
          <span {...props} onfocusin={() => (open = true)} onfocusout={() => (open = false)} class={textClass}>
            {@render children()}
          </span>
        {:else if model.linkHref}
          <a
            {...props}
            href={model.linkHref}
            target={model.external ? '_blank' : undefined}
            rel={model.external ? 'noreferrer' : undefined}
            class={cn(textClass, 'hover:underline')}
          >
            {model.displayText}
          </a>
        {:else}
          <span {...props} role="note" aria-label={`${label}: ${model.tooltipValue}`} class={textClass}>
            {model.displayText}
          </span>
        {/if}
      {/snippet}
    </Tooltip.Trigger>
    <Tooltip.Content
      role="tooltip"
      escapeKeydownBehavior="defer-otherwise-close"
      class="max-h-72 max-w-[min(32rem,calc(100vw-4rem))] overflow-auto text-left break-all whitespace-pre-wrap"
    >
      <span class={cn(monospace && 'font-mono')}>{model.tooltipValue}</span>
    </Tooltip.Content>
  </Tooltip.Root>
  <CopyButton {label} value={model.copyValue} />
</span>
