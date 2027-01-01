<script lang="ts" module>
  import { Alert02Icon, CheckmarkCircle02Icon, InformationCircleIcon } from '@hugeicons/core-free-icons'

  export type BannerTone = 'info' | 'warning' | 'danger' | 'success'

  const tones = {
    info: { icon: InformationCircleIcon, style: 'border-status-info/30 bg-status-info/10 text-status-info' },
    warning: { icon: Alert02Icon, style: 'border-status-warning/30 bg-status-warning/10 text-status-warning' },
    success: {
      icon: CheckmarkCircle02Icon,
      style: 'border-status-success/30 bg-status-success/10 text-status-success',
    },
    danger: { icon: Alert02Icon, style: '' },
  }
</script>

<script lang="ts">
  import { HugeiconsIcon, type IconSvgElement } from '@hugeicons/svelte'
  import type { Snippet } from 'svelte'
  import * as Alert from '$lib/components/ui/alert/index.js'
  import { cn } from '$lib/utils'

  let {
    tone,
    icon,
    title,
    children,
    class: className,
  }: {
    tone: BannerTone
    icon?: IconSvgElement | Snippet
    title?: string | Snippet
    children?: Snippet
    class?: string
  } = $props()
</script>

<Alert.Root variant={tone === 'danger' ? 'destructive' : 'default'} class={cn(tones[tone].style, className)}>
  {#if typeof icon === 'function'}
    {@render icon()}
  {:else}
    <HugeiconsIcon icon={icon ?? tones[tone].icon} strokeWidth={2} aria-hidden="true" />
  {/if}
  {#if title}
    <Alert.Title>
      {#if typeof title === 'string'}
        {title}
      {:else}
        {@render title()}
      {/if}
    </Alert.Title>
  {/if}
  {#if children}
    <Alert.Description class="min-w-0 wrap-anywhere text-inherit">{@render children()}</Alert.Description>
  {/if}
</Alert.Root>
