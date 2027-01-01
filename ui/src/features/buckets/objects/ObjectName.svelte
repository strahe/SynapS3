<script lang="ts">
  import { File01Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import type { Snippet } from 'svelte'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'

  let { objectKey, prefix, children }: { objectKey: string; prefix: string; children?: Snippet } = $props()
  const name = $derived(objectKey.startsWith(prefix) ? objectKey.slice(prefix.length) : objectKey)
</script>

<div class="flex min-w-0 items-center gap-1.5">
  <HugeiconsIcon icon={File01Icon} size={16} class="shrink-0 text-muted-foreground" />
  <CopyableValue label="Object key" value={objectKey} displayValue={name || objectKey} maxLength={36} />
  {@render children?.()}
</div>
