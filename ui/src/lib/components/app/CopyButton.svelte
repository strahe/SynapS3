<script lang="ts">
  import { CheckIcon, Copy01Icon, CopyXIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { onDestroy } from 'svelte'
  import { Button } from '$lib/components/ui/button/index.js'

  let { value, label }: { value: string; label?: string } = $props()

  const target = $derived({ value })
  let result = $state.raw<{ target: typeof target; message: 'Copied' | 'Copy failed' }>()
  const feedback = $derived(result?.target === target ? result.message : 'Copy')
  let request = 0
  let timer: ReturnType<typeof setTimeout> | undefined

  onDestroy(() => {
    request++
    clearTimeout(timer)
  })

  async function copy() {
    const current = ++request
    const source = target
    let message: 'Copied' | 'Copy failed'
    try {
      await navigator.clipboard.writeText(source.value)
      message = 'Copied'
    } catch {
      message = 'Copy failed'
    }

    if (current !== request || source !== target) return
    result = { target: source, message }
    clearTimeout(timer)
    timer = setTimeout(() => {
      result = undefined
    }, 2000)
  }
</script>

<Button
  variant={label ? 'ghost' : 'outline'}
  size={label ? 'icon-xs' : 'default'}
  aria-label={label ? `${feedback} ${label}` : undefined}
  title={label ? feedback : undefined}
  onclick={copy}
>
  <HugeiconsIcon
    icon={feedback === 'Copied' ? CheckIcon : feedback === 'Copy failed' ? CopyXIcon : Copy01Icon}
    strokeWidth={2}
    data-icon="inline-start"
    aria-hidden="true"
  />
  {#if !label}
    {feedback}
  {/if}
</Button>
