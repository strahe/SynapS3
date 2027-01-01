<script lang="ts">
  import { createQuery, useQueryClient } from '@tanstack/svelte-query'
  import type { ObservabilityDataSetObservation } from '@/api/client'
  import { navigate, route } from '@/app/router.svelte'
  import { errorMessage } from '@/lib/errors'
  import {
    storageTopologyAllFilterValue as all,
    buildStorageTopologyGraph,
    buildTopologyProviderOptions,
    clampPageForLoadedTotal,
    findStorageTopologyDataSetObservation,
    findStorageTopologySelection,
    mergeTopologyDataSetSnapshots,
    mergeTopologyStorageConfirmationCounts,
    paginateItems,
    providerRowsForTopologyContext,
    providerRowsFromInventory,
    resolveStorageTopologySelection,
    type StorageTopologyFilters,
    type StorageTopologyPinnedContext,
    type StorageTopologySelection,
    snapshotPageIsPartial,
    storageTopologyDataSetSelection,
    storageTopologyDataSetSelectionSearch,
    storageTopologyPinnedContextForSelection,
    storageTopologyProviderSelection,
    topologyDetailTarget,
    topologySummaryLabel,
  } from '@/lib/storage-topology'
  import {
    cleanStorageTopologySearch,
    clearStorageTopologySelectionSearch,
    type StorageTopologySearchParams,
  } from '@/lib/storage-topology-search'
  import { cn } from '@/lib/utils'
  import { queries } from '@/queries'
  import Banner from '$lib/components/app/Banner.svelte'
  import PageError from '$lib/components/app/PageError.svelte'
  import PageHeader from '$lib/components/app/PageHeader.svelte'
  import RefreshButton from '$lib/components/app/RefreshButton.svelte'
  import { Skeleton } from '$lib/components/ui/skeleton/index.js'
  import InventoryTable from './InventoryTable.svelte'
  import StorageDetails from './StorageDetails.svelte'
  import StorageToolbar from './StorageToolbar.svelte'
  import { createProviderSpeedTest } from './upload-speed'
  import { dataSetLookup, filterSearch, mergeProviders, readStorageSearch } from './view'

  const snapshot = { limit: 500, offset: 0 }
  const pageSize = 20
  const client = useQueryClient()
  const speedTest = createProviderSpeedTest()
  const search = $derived(readStorageSearch(route.search))
  const tab = $derived(search.tab)
  const canvas = $derived(tab === 'topology' ? import('./TopologyCanvas.svelte') : null)
  const filters: StorageTopologyFilters = $derived({
    status: search.status ?? 'all',
    provider: search.provider ?? all,
    bucket: search.bucket ?? all,
    showRetired: search.show_retired ?? false,
  })
  const lookup = $derived(dataSetLookup(search))
  const lookupKey = $derived(lookup ? JSON.stringify(lookup) : undefined)

  let pages = $state({ providers: 1, 'data-sets': 1 })
  const page = $derived(tab === 'topology' ? 1 : pages[tab])
  let pinned = $state.raw<{
    selection: StorageTopologySelection
    context: StorageTopologyPinnedContext
    lookupKey?: string
  } | null>(null)
  const current = $derived(pinned?.lookupKey === lookupKey ? pinned : null)
  const scoped = $derived(Boolean(lookup?.bucketName || lookup?.providerID))
  const localProviders = $derived(tab === 'providers' && filters.bucket !== all)
  const pagedProviders = $derived(tab === 'providers' && !localProviders)
  const pageParams = $derived({
    status: search.status,
    provider_id: search.provider,
    limit: pageSize,
    offset: (page - 1) * pageSize,
  })

  const providers = createQuery(() => queries.observabilityProviders(snapshot))
  const dataSets = createQuery(() => queries.observabilityDataSets(snapshot))
  const linked = createQuery(() =>
    queries.observabilityDataSets(
      {
        ...snapshot,
        provider_id: lookup?.providerID,
        bucket: lookup?.bucketName,
      },
      scoped
    )
  )
  const providerPage = createQuery(() =>
    queries.observabilityProviders(pagedProviders ? pageParams : {}, pagedProviders)
  )
  const dataSetPage = createQuery(() =>
    queries.observabilityDataSets(
      tab === 'data-sets' ? { ...pageParams, bucket: search.bucket } : {},
      tab === 'data-sets'
    )
  )
  const pageQuery = $derived(tab === 'data-sets' ? dataSetPage : pagedProviders ? providerPage : null)
  const sources = $derived(scoped ? [providers, dataSets, linked] : [providers, dataSets])
  const loading = $derived(sources.some((source) => source.isLoading))
  const error = $derived(sources.find((source) => source.error)?.error)
  const partial = $derived(sources.some((source) => source.data && snapshotPageIsPartial(source.data)))
  const refreshing = $derived(sources.some((source) => source.isFetching) || pageQuery?.isFetching)
  const confirmations = $derived(
    mergeTopologyStorageConfirmationCounts([
      dataSets,
      scoped ? linked : undefined,
      tab === 'data-sets' ? dataSetPage : undefined,
    ])
  )

  const graphProviders = $derived(mergeProviders(current?.context.providers ?? [], providers.data?.items ?? []))
  const graphDataSets = $derived.by(() => {
    const base = dataSets.data?.items ?? []
    const selected = current?.context.dataSets
    const rows = selected?.length ? mergeTopologyDataSetSnapshots(selected, base, true) : base
    return scoped && linked.data ? mergeTopologyDataSetSnapshots(rows, linked.data.items, true) : rows
  })
  const providerOptions = $derived(buildTopologyProviderOptions(graphDataSets, graphProviders))
  const bucketOptions = $derived([...new Set(graphDataSets.map((item) => item.facts.bucket_name))].sort())
  const graph = $derived(
    buildStorageTopologyGraph(graphProviders, graphDataSets, {
      ...filters,
      showRetired: tab !== 'topology' || filters.showRetired,
    })
  )

  const contextRows = $derived.by(() => {
    if (!localProviders) return []
    const context =
      filters.status === 'all'
        ? graph
        : buildStorageTopologyGraph(graphProviders, graphDataSets, {
            ...filters,
            status: 'all',
            showRetired: true,
          })
    return providerRowsForTopologyContext(context, graphProviders, filters.status)
  })
  const localPage = $derived(paginateItems(contextRows, { page, pageSize }))
  const providerItems = $derived(pagedProviders ? (providerPage.data?.items ?? []) : [])
  const dataSetItems = $derived(tab === 'data-sets' ? (dataSetPage.data?.items ?? []) : [])
  const detailProviders = $derived(mergeProviders(graphProviders, providerItems))
  const providersByID = $derived(new Map(detailProviders.map((item) => [item.facts.provider_id, item])))
  const detailDataSets = $derived(
    dataSetItems.length ? mergeTopologyDataSetSnapshots(graphDataSets, dataSetItems, true) : graphDataSets
  )
  const linkedItem = $derived(lookup && findStorageTopologyDataSetObservation(detailDataSets, lookup))
  const selection = $derived.by((): StorageTopologySelection | null => {
    if (!lookup) return current?.selection ?? null
    return (
      findStorageTopologySelection(graph, lookup) ??
      (linkedItem ? { type: 'data-set', localDataSetID: linkedItem.facts.local_data_set_id } : null)
    )
  })
  const resolved = $derived(resolveStorageTopologySelection(selection, graph, detailProviders, detailDataSets))
  const target = $derived(resolved && topologyDetailTarget(resolved, graph, detailProviders, detailDataSets))
  const focusID = $derived(lookup && selection?.type === 'node' ? selection.id : null)

  $effect(() => {
    const clamped = clampPageForLoadedTotal(page, pageQuery?.data?.total, pageSize)
    if (page !== clamped) changePage(clamped)
  })

  $effect(() => {
    if (loading) return
    if (!lookup) {
      if (current && !resolved) pinned = null
      return
    }
    if (tab === 'topology' && search.show_retired === undefined && linkedItem?.facts.local_status === 'retired') {
      updateSearch({ ...search, show_retired: true }, true)
      return
    }
    if (selection && !current) pin(selection, lookupKey)
  })

  function updateSearch(next: StorageTopologySearchParams, replace = false) {
    navigate('/storage-topology', { ...cleanStorageTopologySearch(next) }, { replace })
  }

  function changePage(next: number) {
    if (tab !== 'topology') pages[tab] = next
  }

  function changeView(next: StorageTopologySearchParams) {
    pages = { providers: 1, 'data-sets': 1 }
    pinned = null
    updateSearch(clearStorageTopologySelectionSearch({ ...search, ...next }))
  }

  function pin(item: StorageTopologySelection, key?: string) {
    pinned = {
      selection: item,
      lookupKey: key,
      context: storageTopologyPinnedContextForSelection(item, graph, detailProviders, detailDataSets),
    }
  }

  function select(item: StorageTopologySelection | null) {
    if (item) pin(item)
    else pinned = null
    if (lookup) updateSearch(clearStorageTopologySelectionSearch(search))
  }

  function openDataSet(item: ObservabilityDataSetObservation) {
    const next = storageTopologyDataSetSelectionSearch(item)
    pin(storageTopologyDataSetSelection(graph, item.facts.local_data_set_id), JSON.stringify(dataSetLookup(next)))
    updateSearch({ ...search, ...next })
  }

  function refresh() {
    void client.invalidateQueries({ queryKey: ['observabilityProviders'] })
    void client.invalidateQueries({ queryKey: ['observabilityDataSets'] })
  }

  function testUploadSpeed(id: string, name: string) {
    const origin = selection
    return speedTest.start(
      id,
      name,
      () => selection === origin && target?.kind === 'provider' && target.providerID === id
    )
  }
</script>

{#snippet skeleton()}
  <div role="status" aria-label="Loading" class="grid h-full min-h-0 flex-1 grid-cols-3 gap-12 p-6">
    {#each { length: 3 }}
      <div class="flex flex-col gap-4">
        <Skeleton class="h-8" />
        <Skeleton class="h-24" />
        <Skeleton class="h-24" />
      </div>
    {/each}
  </div>
{/snippet}

<div
  data-fill-viewport={tab === 'topology' ? '' : undefined}
  class={cn('flex min-w-0 flex-col gap-4 p-4 sm:gap-6 sm:p-6', tab === 'topology' && 'flex-1 pb-0 sm:pb-0')}
>
  <PageHeader
    class="shrink-0 flex-row items-start justify-between"
    title="Storage"
    description={topologySummaryLabel(graph)}
  >
    {#snippet actions()}
      <RefreshButton onClick={refresh} {refreshing} />
    {/snippet}
  </PageHeader>
  <StorageToolbar
    {tab}
    {filters}
    providers={providerOptions}
    buckets={bucketOptions}
    onTabChange={(tab) => changeView({ tab })}
    onChange={(next) => changeView(filterSearch({ ...filters, ...next }))}
  />

  {#if !loading && !error && partial}
    <Banner tone="warning" title="Topology is incomplete" class="shrink-0">
      It shows up to 500 providers and 500 data sets. Some links and filter options may be missing.
    </Banner>
  {/if}

  {#await canvas}
    {@render skeleton()}
  {:then module}
    {#if loading && !current}
      {@render skeleton()}
    {:else if error}
      <PageError title="Could not load storage topology" description={errorMessage(error)} onRetry={refresh} />
    {:else if module}
      <div class="min-h-32 flex-1 overflow-hidden rounded-md border bg-card">
        <module.default {graph} {selection} {focusID} resetKey={JSON.stringify(filters)} onSelect={select} />
      </div>
    {:else}
      {#key tab}
        <InventoryTable
          inventory={tab === 'providers'
            ? {
                kind: 'providers',
                scoped: localProviders,
                rows: localProviders ? localPage.items : providerRowsFromInventory(providerItems),
                select: (id) => select(storageTopologyProviderSelection(graph, id)),
                isTesting: speedTest.isTesting,
                testUploadSpeed: speedTest.start,
              }
            : {
                kind: 'data-sets',
                rows: dataSetItems,
                providers: providersByID,
                confirmations,
                select: openDataSet,
              }}
          page={localProviders ? localPage.page : page}
          total={localProviders ? contextRows.length : (pageQuery?.data?.total ?? 0)}
          {pageSize}
          loading={pageQuery?.isLoading ?? false}
          error={pageQuery?.error}
          onPageChange={changePage}
          onRetry={() => void pageQuery?.refetch()}
        />
      {/key}
    {/if}

    <StorageDetails
      {target}
      starting={target?.kind === 'provider' && speedTest.isTesting(target.providerID)}
      {testUploadSpeed}
      {providersByID}
      {confirmations}
      onClose={() => select(null)}
      toProvider={(id) => select(storageTopologyProviderSelection(graph, id))}
      toDataSet={(id) => select(storageTopologyDataSetSelection(graph, id))}
    />
  {:catch}
    <PageError title="Could not load storage topology" onRetry={() => window.location.reload()} />
  {/await}
</div>
