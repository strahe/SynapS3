<script lang="ts" module>
  import { createSubscriber } from 'svelte/reactivity'
  import { timeAgo } from '$lib/utils'

  const watchClock = createSubscriber((update) => {
    const timer = setInterval(update, 60_000)
    return () => clearInterval(timer)
  })

  function relativeTime(value: string) {
    watchClock()
    return timeAgo(value)
  }
</script>

<script lang="ts">
  let { value, class: className }: { value?: string | null; class?: string } = $props()
  const date = $derived(value ? new Date(value) : null)
</script>

{#if value && date && !Number.isNaN(date.getTime())}
  <time datetime={value} title={date.toLocaleString()} class={className}>{relativeTime(value)}</time>
{:else}
  <span class={className}>—</span>
{/if}
