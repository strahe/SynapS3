<script lang="ts">
  import type { FilecoinReadinessData } from '@/api/client'
  import { errorMessage } from '@/lib/errors'
  import {
    filecoinReadinessStatusLabel,
    filecoinReadinessStatusTone,
    filecoinReadinessSummary,
  } from '@/lib/filecoin-readiness'
  import FilecoinReadinessDialog from '$lib/components/app/FilecoinReadinessDialog.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import { Button } from '$lib/components/ui/button/index.js'

  let {
    data,
    pending,
    error,
  }: {
    data?: FilecoinReadinessData
    pending: boolean
    error: Error | null
  } = $props()
  let open = $state(false)
  const status = $derived(data?.status ?? 'unknown')
</script>

<div class="mb-4 flex flex-wrap items-center justify-between gap-2 rounded-md border px-3 py-2">
  <div class="flex min-w-0 flex-1 items-center gap-2" role="status">
    <StatusBadge tone={filecoinReadinessStatusTone(status)}>
      {pending ? 'Checking' : filecoinReadinessStatusLabel(status)}
    </StatusBadge>
    <span class="min-w-0 wrap-anywhere text-muted-foreground">
      {#if pending}
        Checking unsaved Filecoin settings…
      {:else if error}
        Could not check Filecoin settings. {errorMessage(error)}
      {:else}
        {filecoinReadinessSummary(data)}
      {/if}
    </span>
  </div>
  <Button variant="outline" size="sm" disabled={!data} onclick={() => (open = true)}>Details</Button>
</div>

<FilecoinReadinessDialog title="Filecoin settings check" {data} {open} onOpenChange={(next) => (open = next)} />
