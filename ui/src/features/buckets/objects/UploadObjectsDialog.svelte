<script lang="ts">
  import { RotateLeft01Icon, Upload01Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { useQueryClient } from '@tanstack/svelte-query'
  import { onDestroy } from 'svelte'
  import { toast } from 'svelte-sonner'
  import { APIError, api, getAdminAuthEpoch, validateFOCUploadSize } from '@/api/client'
  import { UploadLimitError } from '@/api/errors'
  import { getPendingLogout } from '@/app/auth-session'
  import { errorMessage } from '@/lib/errors'
  import { refreshAfterEvent } from '@/lib/event-refresh'
  import { retirePreviousVersion } from '@/lib/object-version-cache'
  import { duplicateObjectUploadKeys, objectUploadKey } from '@/lib/s3-prefix'
  import type { StatusTone } from '@/lib/status'
  import { formatBytes, formatNumber } from '@/lib/utils'
  import Banner from '$lib/components/app/Banner.svelte'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import DataTableFrame from '$lib/components/app/DataTableFrame.svelte'
  import EmptyState from '$lib/components/app/EmptyState.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import { tableHeaderRowClassName } from '$lib/components/app/table'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Dialog from '$lib/components/ui/dialog/index.js'
  import * as Field from '$lib/components/ui/field/index.js'
  import { Input } from '$lib/components/ui/input/index.js'
  import { Progress } from '$lib/components/ui/progress/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'
  import * as Table from '$lib/components/ui/table/index.js'

  interface UploadItem {
    file: File
    key: string
    status: 'queued' | 'uploading' | 'success' | 'failed'
    percent: number
    retryable: boolean
    error?: string
  }

  let {
    bucketName,
    prefix,
    maxObjectSize,
    open = $bindable(),
    onUploaded,
  }: {
    bucketName: string
    prefix: string
    maxObjectSize?: number
    open: boolean
    onUploaded: () => void
  } = $props()

  const statuses = {
    queued: { label: 'Queued', tone: 'neutral' },
    uploading: { label: 'Uploading', tone: 'info' },
    success: { label: 'Uploaded', tone: 'success' },
    failed: { label: 'Failed', tone: 'danger' },
  } satisfies Record<UploadItem['status'], { label: string; tone: StatusTone }>
  const retryWarning =
    'Check the version history before retrying. If a file was already stored, retrying it may create a new version.'

  let input = $state<HTMLInputElement | null>(null)
  let inputValue = $state('')
  let title = $state<HTMLHeadingElement | null>(null)
  let items = $state<UploadItem[]>([])
  let uploading = $state(false)
  const queued = $derived(items.some((item) => item.status === 'queued'))
  const retryable = $derived(items.some((item) => item.status === 'failed' && item.retryable))
  const finished = $derived(!uploading && items.length > 0 && items.every((item) => item.status === 'success'))
  const client = useQueryClient()
  const pendingLogout = getPendingLogout()
  let disposed = false
  onDestroy(() => {
    disposed = true
  })

  function setOpen(next: boolean) {
    if (uploading) return
    open = next
    if (!open) items = []
  }

  function selectFiles(control: HTMLInputElement) {
    const files = Array.from(control.files ?? [])
    const targets = files.map((file) => ({ file, key: objectUploadKey(prefix, file.name) }))
    const duplicates = new Set(duplicateObjectUploadKeys(targets.map(({ key }) => key)))
    items = targets.map(({ file, key }) => {
      const error =
        validateFOCUploadSize(file.size, maxObjectSize) ??
        (duplicates.has(key) ? 'Duplicate object key in selected files' : undefined)
      return { file, key, error, status: error ? 'failed' : 'queued', percent: 0, retryable: false }
    })
    inputValue = ''
  }

  async function upload(status: 'queued' | 'failed') {
    if (uploading) return
    const targets = items.filter((item) => item.status === status && (status === 'queued' || item.retryable))
    const name = bucketName
    const limit = maxObjectSize
    const epoch = getAdminAuthEpoch()
    const failures: { target: string; reason?: string }[] = []
    function update(item: UploadItem, fields: Partial<UploadItem>) {
      if (!disposed && epoch === getAdminAuthEpoch()) Object.assign(item, fields)
    }

    title?.focus({ preventScroll: true })
    uploading = true
    let uploaded = false
    for (const item of targets) {
      await pendingLogout()
      if (epoch !== getAdminAuthEpoch()) return
      const target = `${name}/${item.key}`
      const sizeError = validateFOCUploadSize(item.file.size, limit)
      if (sizeError) {
        update(item, { status: 'failed', error: sizeError, retryable: false })
        failures.push({ target, reason: sizeError })
        continue
      }
      update(item, { status: 'uploading', percent: 0, error: undefined, retryable: false })
      try {
        const saved = await api.uploadBucketObject(name, {
          key: item.key,
          file: item.file,
          maxObjectSize: limit,
          onProgress: ({ percent }) => {
            if (item.status === 'uploading') update(item, { percent: Math.max(0, Math.min(100, percent)) })
          },
        })
        if (epoch !== getAdminAuthEpoch()) return
        retirePreviousVersion(client, name, saved)
        uploaded = true
        update(item, { status: 'success', percent: 100 })
      } catch (error) {
        const message = errorMessage(error, 'Could not upload the file. Try again.')
        const rejected = error instanceof APIError && error.status >= 400 && error.status < 500
        update(item, { status: 'failed', error: message, retryable: !(error instanceof UploadLimitError) })
        failures.push({ target, reason: rejected ? message : undefined })
      }
    }
    await pendingLogout()
    if (epoch !== getAdminAuthEpoch()) return
    if (uploaded || failures.some(({ reason }) => reason === undefined)) {
      for (const key of ['bucket', 'objects', 'deletedObjects', 'bucketStorageRiskVersions']) {
        refreshAfterEvent(client, [key, name])
      }
      refreshAfterEvent(client, ['buckets'])
      refreshAfterEvent(client, ['tasks'])
    }
    if (disposed) {
      for (const { target, reason } of failures) {
        toast.error(reason ? `Could not upload ${target}` : `Could not confirm upload of ${target}`, {
          description: reason ?? retryWarning,
          duration: Infinity,
          closeButton: true,
        })
      }
      return
    }
    uploading = false
    if (uploaded) onUploaded()
  }
</script>

<Dialog.Root bind:open={() => open, setOpen}>
  <Dialog.Content
    class="max-h-[calc(100dvh-2rem)] overflow-y-auto sm:max-w-3xl [&>*]:min-w-0"
    showCloseButton={!uploading}
  >
    <Dialog.Header>
      <Dialog.Title bind:ref={title} tabindex={-1} class="outline-none">Upload files</Dialog.Title>
      <Dialog.Description>
        Files upload to <span class="font-mono wrap-anywhere">{bucketName}/{prefix}</span>
      </Dialog.Description>
    </Dialog.Header>
    <Field.Group>
      <Field.Field data-disabled={uploading}>
        <Field.Label for="object-upload-files">Files</Field.Label>
        <Input
          bind:ref={input}
          bind:value={inputValue}
          id="object-upload-files"
          type="file"
          multiple
          disabled={uploading}
          onchange={(event) => selectFiles(event.currentTarget)}
          class="sr-only"
        />
        <div class="flex flex-col gap-2 sm:flex-row sm:items-center">
          <Button variant="outline" onclick={() => input?.click()} disabled={uploading}>
            <HugeiconsIcon icon={Upload01Icon} data-icon="inline-start" /> Select files
          </Button>
          <span class="text-muted-foreground">
            {formatNumber(items.length)} selected file{items.length === 1 ? '' : 's'}
          </span>
        </div>
        {#if maxObjectSize != null}
          <Field.Description>Maximum size: {formatBytes(maxObjectSize)}</Field.Description>
        {/if}
      </Field.Field>
    </Field.Group>

    {#if items.length === 0}
      <EmptyState title="No files selected" class="min-h-44">
        {#snippet icon()}
          <HugeiconsIcon icon={Upload01Icon} />
        {/snippet}
      </EmptyState>
    {:else}
      <DataTableFrame class="max-h-80 overflow-y-auto">
        <Table.Root class="min-w-[680px] table-fixed">
          <Table.Header>
            <Table.Row class={tableHeaderRowClassName}>
              <Table.Head class="w-[30%] px-3">Name</Table.Head>
              <Table.Head class="w-[14%] px-3 text-right">Size</Table.Head>
              <Table.Head class="w-[14%] px-3">Status</Table.Head>
              <Table.Head class="w-[20%] px-3">Progress</Table.Head>
              <Table.Head class="w-[22%] px-3">Message</Table.Head>
            </Table.Row>
          </Table.Header>
          <Table.Body>
            {#each items as item (item)}
              <Table.Row>
                <Table.Cell class="px-3">
                  <span class="block truncate" title={item.key}>{item.file.name}</span>
                </Table.Cell>
                <Table.Cell class="px-3 text-right">{formatBytes(item.file.size)}</Table.Cell>
                <Table.Cell class="px-3">
                  <StatusBadge tone={statuses[item.status].tone}>{statuses[item.status].label}</StatusBadge>
                </Table.Cell>
                <Table.Cell class="px-3">
                  <div class="flex items-center gap-2" title="{item.percent}% uploaded">
                    <Progress value={item.percent} aria-label="Upload progress" class="min-w-0 flex-1" />
                    <span class="w-8 shrink-0 text-right font-mono text-[10px] text-muted-foreground">
                      {item.percent}%
                    </span>
                  </div>
                </Table.Cell>
                <Table.Cell class="px-3">
                  {#if item.error}
                    <CopyableValue label="Upload error" value={item.error} />
                  {:else}
                    —
                  {/if}
                </Table.Cell>
              </Table.Row>
            {/each}
          </Table.Body>
        </Table.Root>
      </DataTableFrame>
    {/if}
    {#if retryable && !uploading}
      <Banner tone="warning">{retryWarning}</Banner>
    {/if}
    <Dialog.Footer>
      {#if finished}
        <Button onclick={() => setOpen(false)}>Done</Button>
      {:else}
        <Button variant="outline" onclick={() => setOpen(false)} disabled={uploading}>Close</Button>
        {#if retryable}
          <Button variant="outline" onclick={() => upload('failed')} disabled={uploading}>
            <HugeiconsIcon icon={RotateLeft01Icon} data-icon="inline-start" /> Retry failed
          </Button>
        {/if}
        <Button onclick={() => upload('queued')} disabled={uploading || !queued}>
          {#if uploading}
            <Spinner data-icon="inline-start" />
          {:else}
            <HugeiconsIcon icon={Upload01Icon} data-icon="inline-start" />
          {/if}
          Upload
        </Button>
      {/if}
    </Dialog.Footer>
  </Dialog.Content>
</Dialog.Root>
