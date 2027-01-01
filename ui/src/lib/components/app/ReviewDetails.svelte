<script lang="ts" module>
  export interface ReviewDetailRow {
    id: string
    label: string
    value: string
    copyable?: boolean
    monospace?: boolean
    displayValue?: string
    maxLength?: number
  }
</script>

<script lang="ts">
  import { cn } from '$lib/utils'
  import CopyableValue from './CopyableValue.svelte'

  let { rows }: { rows: readonly ReviewDetailRow[] } = $props()
</script>

<dl class="grid gap-3 rounded-md border bg-muted/30 p-3 text-xs">
  {#each rows as row (row.id)}
    <div class="grid min-w-0 gap-1">
      <dt class="text-muted-foreground">{row.label}</dt>
      <dd class="min-w-0">
        {#if row.copyable && row.value.trim() && row.value !== '—'}
          <CopyableValue
            label={row.label}
            value={row.value}
            displayValue={row.displayValue}
            monospace={row.monospace ?? true}
            maxLength={row.maxLength}
          />
        {:else}
          <span class={cn('break-all', row.monospace !== false && 'font-mono')}>
            {row.displayValue ?? row.value}
          </span>
        {/if}
      </dd>
    </div>
  {/each}
</dl>
