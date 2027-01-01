<script lang="ts">
  import { Alert02Icon, BanIcon, CheckmarkCircle02Icon, Clock01Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { createQuery } from '@tanstack/svelte-query'
  import type { ObjectState, ObjectStatus, UploadTransferProgress } from '@/api/client'
  import { objectStateLabel } from '@/lib/storage-status-labels'
  import { formatBytes } from '@/lib/utils'
  import { queries } from '@/queries'
  import UploadProgressRing, { uploadProgressPercent } from '$lib/components/app/UploadProgressRing.svelte'
  import { buttonVariants } from '$lib/components/ui/button/index.js'
  import * as Tooltip from '$lib/components/ui/tooltip/index.js'

  let {
    bucketName,
    versionID,
    state: objectState,
    status,
    progress,
  }: {
    bucketName: string
    versionID: string
    state: ObjectState
    status: ObjectStatus
    progress?: UploadTransferProgress
  } = $props()

  let open = $state(false)
  const detail = createQuery(() =>
    queries.objectStatusDetail(bucketName, open && status === 'warning' ? versionID : '')
  )
  const percent = $derived(status === 'uploading' ? uploadProgressPercent(progress) : null)
  const label = $derived(objectStateLabel(objectState, status, percent))
</script>

<Tooltip.Root bind:open>
  <Tooltip.Trigger
    type="button"
    class={buttonVariants({ variant: 'ghost', size: 'icon-sm' })}
    aria-label="{label} status"
  >
    {#if percent !== null}
      <UploadProgressRing {percent} compact>
        <HugeiconsIcon icon={Clock01Icon} class="animate-spin text-status-info" />
      </UploadProgressRing>
    {:else if status === 'success'}
      <HugeiconsIcon icon={CheckmarkCircle02Icon} class="text-status-success" />
    {:else if status === 'warning'}
      <HugeiconsIcon icon={Alert02Icon} class="text-status-warning" />
    {:else if status === 'unavailable'}
      <HugeiconsIcon icon={BanIcon} class="text-status-danger" />
    {:else}
      <HugeiconsIcon icon={Clock01Icon} class="text-status-info" />
    {/if}
  </Tooltip.Trigger>
  <Tooltip.Content side="top">
    <div class="flex max-w-xs flex-col gap-1 whitespace-normal wrap-anywhere">
      <span class="font-medium">{label}</span>
      {#if percent !== null && progress}
        <span>{formatBytes(progress.uploaded_bytes)} of {formatBytes(progress.total_bytes)} uploaded</span>
      {/if}
      {#if status === 'warning'}
        <span>
          {#if detail.isLoading}
            Loading issue details
          {:else if detail.error}
            Could not load issue details
          {:else}
            {detail.data?.message || 'No issue details recorded'}
          {/if}
        </span>
      {/if}
    </div>
  </Tooltip.Content>
</Tooltip.Root>
