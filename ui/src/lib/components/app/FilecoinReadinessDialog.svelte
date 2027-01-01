<script lang="ts">
  import type { FilecoinReadinessData } from '@/api/client'
  import {
    filecoinReadinessCheckTitle,
    filecoinReadinessStatusDescription,
    filecoinReadinessStatusLabel,
    filecoinReadinessStatusTone,
    importantFilecoinReadinessChecks,
    isDismissibleFilecoinReadinessCheck,
  } from '@/lib/filecoin-readiness'
  import Banner from '$lib/components/app/Banner.svelte'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Dialog from '$lib/components/ui/dialog/index.js'

  let {
    title,
    data,
    open,
    onOpenChange,
    dismissedCheckIds,
    onDismissCheck,
  }: {
    title: string
    data: FilecoinReadinessData | null | undefined
    open: boolean
    onOpenChange: (open: boolean) => void
    dismissedCheckIds?: ReadonlySet<string>
    onDismissCheck?: (id: string) => void
  } = $props()

  const checks = $derived(data ? importantFilecoinReadinessChecks(data.checks, dismissedCheckIds) : [])
</script>

<Dialog.Root open={open && !!data} {onOpenChange}>
  <Dialog.Content class="max-h-[90dvh] overflow-y-auto sm:max-w-xl">
    {#if data}
      <Dialog.Header>
        <Dialog.Title class="flex flex-wrap items-center gap-2">
          {title}
          <StatusBadge tone={filecoinReadinessStatusTone(data.status)}>
            {filecoinReadinessStatusLabel(data.status)}
          </StatusBadge>
        </Dialog.Title>
        <Dialog.Description class="sr-only">{filecoinReadinessStatusDescription(data.status)}</Dialog.Description>
      </Dialog.Header>
      <div class="flex max-h-[min(62dvh,32rem)] min-w-0 flex-col gap-2 overflow-y-auto">
        {#each checks as check (check.id)}
          <section class="flex min-w-0 flex-col gap-1 rounded-md border p-3">
            <div class="flex flex-wrap items-center justify-between gap-2">
              <h3 class="font-medium">{filecoinReadinessCheckTitle(check.id)}</h3>
              <StatusBadge tone={filecoinReadinessStatusTone(check.status)}>
                {filecoinReadinessStatusLabel(check.status)}
              </StatusBadge>
            </div>
            <p class="wrap-anywhere text-muted-foreground">{check.message}</p>
            {#if check.action}
              <p class="flex flex-col wrap-anywhere"><span class="font-medium">Next step</span>{check.action}</p>
            {/if}
            {#if onDismissCheck && isDismissibleFilecoinReadinessCheck(check.id)}
              <Button variant="outline" size="sm" class="self-end" onclick={() => onDismissCheck?.(check.id)}>
                Dismiss
              </Button>
            {/if}
          </section>
        {:else}
          <Banner tone="success">No action needed.</Banner>
        {/each}
        {#each Object.entries(data.partial_errors ?? {}) as [field, detail] (field)}
          <div class="flex min-w-0 flex-col gap-1 rounded-md border p-3">
            <span class="font-medium">
              {field.startsWith('provider:') ? `Provider ${field.slice('provider:'.length)}` : 'Check details'}
            </span>
            <CopyableValue label="Error details" value={detail} maxLength={120} class="w-full" />
          </div>
        {/each}
      </div>
    {/if}
  </Dialog.Content>
</Dialog.Root>
