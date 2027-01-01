<script lang="ts">
  import { NotificationOff01Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { createQuery } from '@tanstack/svelte-query'
  import { SvelteSet } from 'svelte/reactivity'
  import {
    filecoinReadinessStatusLabel,
    filecoinReadinessStatusTone,
    isDismissibleFilecoinReadinessCheck,
    readDismissedFilecoinReadinessChecks,
    writeDismissedFilecoinReadinessCheck,
  } from '@/lib/filecoin-readiness'
  import { queries } from '@/queries'
  import Banner from '$lib/components/app/Banner.svelte'
  import FilecoinReadinessDialog from '$lib/components/app/FilecoinReadinessDialog.svelte'
  import RefreshButton from '$lib/components/app/RefreshButton.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import { globalFilecoinReadinessAlertState } from './root-content'

  const readiness = createQuery(() => queries.filecoinReadiness())
  let detailsOpen = $state(false)
  const dismissedCheckIds = new SvelteSet(readDismissedFilecoinReadinessChecks())
  const notice = $derived(
    globalFilecoinReadinessAlertState({
      enabled: true,
      data: readiness.data,
      error: readiness.error,
      dismissedCheckIds,
    })
  )

  function dismissCheck(id: string) {
    writeDismissedFilecoinReadinessCheck(id, true)
    dismissedCheckIds.add(id)
  }
</script>

{#if notice.show}
  <div class="w-full min-w-0 shrink-0 px-6 pt-6">
    <Banner tone={notice.failed || notice.status === 'blocked' ? 'danger' : 'warning'}>
      {#snippet title()}
        <span class="flex flex-wrap items-center gap-2">
          {notice.title}
          {#if !notice.failed}
            <StatusBadge tone={filecoinReadinessStatusTone(notice.status)}>
              {filecoinReadinessStatusLabel(notice.status)}
            </StatusBadge>
          {/if}
        </span>
      {/snippet}
      <div class="flex w-full flex-wrap items-center justify-between gap-3">
        <span class="min-w-0 flex-1 wrap-anywhere">{notice.summary}</span>
        <div class="flex flex-wrap gap-2">
          {#if notice.primaryCheck && isDismissibleFilecoinReadinessCheck(notice.primaryCheck.id)}
            <Button
              variant="outline"
              size="sm"
              onclick={() => notice.show && notice.primaryCheck && dismissCheck(notice.primaryCheck.id)}
            >
              <HugeiconsIcon icon={NotificationOff01Icon} data-icon="inline-start" aria-hidden="true" /> Dismiss
            </Button>
          {/if}
          <RefreshButton
            onClick={() => readiness.refetch()}
            refreshing={readiness.isFetching}
            disabled={readiness.isFetching}
          />
          <Button
            variant="outline"
            size="sm"
            disabled={!notice.details}
            onclick={() => {
              detailsOpen = true
            }}
          >
            Details
          </Button>
        </div>
      </div>
    </Banner>
  </div>
  <FilecoinReadinessDialog
    title="Filecoin readiness"
    data={notice.details}
    open={detailsOpen}
    onOpenChange={(open) => {
      detailsOpen = open
    }}
    {dismissedCheckIds}
    onDismissCheck={dismissCheck}
  />
{/if}
