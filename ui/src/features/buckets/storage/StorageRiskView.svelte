<script lang="ts">
  import { Alert02Icon, ArrowLeft02Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { createQuery } from '@tanstack/svelte-query'
  import type { BucketDetail, BucketStorageRiskVersion } from '@/api/client'
  import { navigate, restoreListScroll, route } from '@/app/router.svelte'
  import ObjectProvenanceDialog from '@/features/buckets/objects/ObjectProvenanceDialog.svelte'
  import type { BucketRouteSearch } from '@/lib/bucket-route-search'
  import { errorMessage } from '@/lib/errors'
  import { replicaLabel } from '@/lib/storage-status-labels'
  import { queries } from '@/queries'
  import CursorPagination from '$lib/components/app/CursorPagination.svelte'
  import EmptyState from '$lib/components/app/EmptyState.svelte'
  import PageError from '$lib/components/app/PageError.svelte'
  import TableSkeleton from '$lib/components/app/TableSkeleton.svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Field from '$lib/components/ui/field/index.js'
  import { Input } from '$lib/components/ui/input/index.js'
  import * as Select from '$lib/components/ui/select/index.js'
  import StorageRiskTable from './StorageRiskTable.svelte'

  type RiskMarkers = [key: string, version: string, createdAt: string, staleBefore: string]

  let { bucket, search }: { bucket: BucketDetail; search: BucketRouteSearch } = $props()

  const allDataSets = '__all__'
  const items = $derived([
    { value: allDataSets, label: 'All data sets' },
    ...(bucket.data_sets ?? []).map((row) => ({
      value: row.id.toString(),
      label: `${replicaLabel(row.copy_index)} · #${row.id}`,
    })),
  ])
  const exactKey = $derived(search.risk_key)
  const prefix = $derived(exactKey ? undefined : search.risk_prefix)
  const dataSetID = $derived(search.risk_dataset ? Number(search.risk_dataset) : undefined)
  const filtered = $derived(Boolean(prefix || exactKey || dataSetID))
  let { prefixInput, keyInput, dataSetInput } = $derived({
    prefixInput: prefix ?? '',
    keyInput: exactKey ?? '',
    dataSetInput: dataSetID?.toString() ?? allDataSets,
  })
  let provenance = $state.raw<BucketStorageRiskVersion | null>(null)

  const risk = createQuery(() =>
    queries.bucketStorageRiskVersions(bucket.name, {
      prefix,
      key: exactKey,
      local_data_set_id: dataSetID,
      key_marker: search.risk_key_marker,
      version_marker: search.risk_version_marker,
      created_at_marker: search.risk_created_at_marker,
      stale_before: search.risk_stale_before,
      limit: 50,
    })
  )

  restoreListScroll(() => risk.isSuccess)

  const current = $derived<RiskMarkers>([
    search.risk_key_marker ?? '',
    search.risk_version_marker ?? '',
    search.risk_created_at_marker ?? '',
    search.risk_stale_before ?? '',
  ])
  const next = $derived.by((): RiskMarkers | null => {
    const page = risk.data
    if (
      !page?.has_more ||
      !page.next_key_marker ||
      !page.next_version_marker ||
      !page.next_created_at_marker ||
      !page.stale_before
    )
      return null
    return [page.next_key_marker, page.next_version_marker, page.next_created_at_marker, page.stale_before]
  })

  function isMarkerTuple(value: unknown): value is RiskMarkers {
    return Array.isArray(value) && value.length === 4 && value.every((entry) => typeof entry === 'string')
  }

  const markerHistory = $derived.by(() => {
    const pages = route.state.bucketRiskMarkers
    return Array.isArray(pages) ? pages.filter(isMarkerTuple) : []
  })

  function goToPage([key, version, createdAt, staleBefore]: RiskMarkers, previous: RiskMarkers[]) {
    navigate(
      route.pathname,
      {
        tab: 'storage',
        risk: true,
        risk_prefix: prefix,
        risk_key: exactKey,
        risk_dataset: search.risk_dataset,
        risk_key_marker: key || undefined,
        risk_version_marker: version || undefined,
        risk_created_at_marker: createdAt || undefined,
        risk_stale_before: staleBefore || undefined,
      },
      { state: { bucketRiskMarkers: previous } }
    )
  }

  function applyFilters(event: SubmitEvent) {
    event.preventDefault()
    const id = Number(dataSetInput)
    navigate(route.pathname, {
      tab: 'storage',
      risk: true,
      risk_prefix: keyInput ? undefined : prefixInput || undefined,
      risk_key: keyInput || undefined,
      risk_dataset: Number.isInteger(id) && id > 0 ? id.toString() : undefined,
    })
  }

  function clearFilters() {
    prefixInput = ''
    keyInput = ''
    dataSetInput = allDataSets
    navigate(route.pathname, { tab: 'storage', risk: true })
  }
</script>

<section class="flex min-w-0 scroll-mt-4 flex-col gap-4">
  <div class="flex min-w-0 flex-col gap-2 sm:flex-row sm:items-center sm:justify-between">
    <div class="min-w-0">
      <h2 tabindex="-1" class="truncate text-sm font-semibold outline-none">Affected versions</h2>
      <p class="text-xs text-muted-foreground">Retained versions with a replica on a data set that needs attention.</p>
    </div>
    <Button variant="outline" size="sm" onclick={() => navigate(route.pathname, { tab: 'storage' })} class="w-fit">
      <HugeiconsIcon icon={ArrowLeft02Icon} data-icon="inline-start" aria-hidden="true" />
      Data sets
    </Button>
  </div>

  {#if risk.error}
    <PageError
      title="Could not load affected versions"
      description={errorMessage(risk.error)}
      onRetry={() => risk.refetch()}
      retrying={risk.isFetching}
    />
  {:else}
    <form onsubmit={applyFilters}>
      <Field.Group class="gap-2 sm:flex-row sm:flex-wrap sm:items-end">
        <Field.Field class="min-w-0 gap-1 sm:w-56" data-disabled={Boolean(keyInput)}>
          <Field.Label for="storage-risk-prefix">Key prefix</Field.Label>
          <Input
            id="storage-risk-prefix"
            bind:value={prefixInput}
            disabled={Boolean(keyInput)}
            placeholder="objects/"
          />
        </Field.Field>
        <Field.Field class="min-w-0 gap-1 sm:w-56" data-disabled={Boolean(prefixInput)}>
          <Field.Label for="storage-risk-key">Exact key</Field.Label>
          <Input
            id="storage-risk-key"
            bind:value={keyInput}
            disabled={Boolean(prefixInput)}
            placeholder="objects/file.bin"
          />
        </Field.Field>
        <Field.Field class="min-w-0 gap-1 sm:w-56">
          <Field.Label for="storage-risk-dataset">Data set</Field.Label>
          <Select.Root type="single" {items} bind:value={dataSetInput}>
            <Select.Trigger id="storage-risk-dataset" class="w-full"><Select.Value /></Select.Trigger>
            <Select.Content>
              <Select.Group>
                {#each items as item (item.value)}
                  <Select.Item value={item.value} label={item.label} />
                {/each}
              </Select.Group>
            </Select.Content>
          </Select.Root>
        </Field.Field>
        <div class="flex gap-2">
          <Button type="submit" variant="outline" size="sm">Apply</Button>
          <Button variant="ghost" size="sm" onclick={clearFilters}>Clear</Button>
        </div>
      </Field.Group>
    </form>

    {#if risk.isLoading}
      <TableSkeleton />
    {:else if risk.data?.versions?.length}
      <StorageRiskTable versions={risk.data.versions} onOpenProvenance={(version) => (provenance = version)} />
    {:else}
      <EmptyState title={filtered ? 'No affected versions match these filters' : 'No affected versions'}>
        {#snippet icon()}
          <HugeiconsIcon icon={Alert02Icon} aria-hidden="true" />
        {/snippet}
      </EmptyState>
    {/if}
    <CursorPagination
      disabled={risk.isLoading}
      hasPrevious={current.some(Boolean)}
      hasNext={Boolean(next)}
      onPrevious={() => goToPage(markerHistory.at(-1) ?? ['', '', '', ''], markerHistory.slice(0, -1))}
      onNext={() => {
        if (next) goToPage(next, [...markerHistory, current])
      }}
    />
  {/if}
</section>

{#if provenance}
  <ObjectProvenanceDialog
    bucketName={bucket.name}
    objectKey={provenance.key}
    versionID={provenance.version_id}
    open
    onOpenChange={(open) => {
      if (!open) provenance = null
    }}
  />
{/if}
