<script lang="ts">
  import { providerRegistryLabel } from '@/lib/provider-display'
  import {
    storageTopologyAllFilterValue as all,
    observabilityStatusOptions,
    type StorageTopologyFilters,
    type StorageTopologyProviderOption,
  } from '@/lib/storage-topology'
  import { cn, enumLabel } from '@/lib/utils'
  import * as Field from '$lib/components/ui/field/index.js'
  import * as Select from '$lib/components/ui/select/index.js'
  import { Switch } from '$lib/components/ui/switch/index.js'
  import * as Tabs from '$lib/components/ui/tabs/index.js'
  import { type StorageSearch, tabs } from './view'

  let {
    tab,
    filters,
    providers,
    buckets,
    onTabChange,
    onChange,
  }: {
    tab: StorageSearch['tab']
    filters: StorageTopologyFilters
    providers: StorageTopologyProviderOption[]
    buckets: string[]
    onTabChange: (tab: string) => void
    onChange: (next: Partial<StorageTopologyFilters>) => void
  } = $props()

  type Option = { value: string; label: string }
  const statuses = observabilityStatusOptions.map((value) => ({
    value,
    label: value === 'all' ? 'All statuses' : enumLabel(value),
  }))

  function options(title: string, list: Option[], value: string, label: string) {
    const items = [{ value: all, label: title }, ...list]
    if (!items.some((item) => item.value === value)) items.push({ value, label: `${label} (not in snapshot)` })
    return items
  }

  const providerOptions = $derived(
    options('All providers', providers, filters.provider, providerRegistryLabel(filters.provider))
  )
  const bucketOptions = $derived(
    options(
      'All buckets',
      buckets.map((value) => ({ value, label: value })),
      filters.bucket,
      filters.bucket
    )
  )
</script>

{#snippet filter(
  id: string,
  label: string,
  value: string,
  items: Option[],
  width: string,
  onValueChange: (s: string) => void
)}
  <Field.Field orientation="horizontal" class="w-auto">
    <Field.Label for={id}>{label}</Field.Label>
    <Select.Root type="single" {value} {items} {onValueChange}>
      <Select.Trigger {id} class={width}><Select.Value /></Select.Trigger>
      <Select.Content>
        <Select.Group>
          {#each items as item (item.value)}
            <Select.Item value={item.value} label={item.label}>{item.label}</Select.Item>
          {/each}
        </Select.Group>
      </Select.Content>
    </Select.Root>
  </Field.Field>
{/snippet}

<div class="flex shrink-0 flex-wrap items-center justify-between gap-3">
  <Tabs.Root value={tab} onValueChange={onTabChange} class="min-w-0">
    <Tabs.List class="max-w-full justify-start overflow-x-auto">
      {#each tabs as item (item.value)}
        <Tabs.Trigger value={item.value}>{item.label}</Tabs.Trigger>
      {/each}
    </Tabs.List>
  </Tabs.Root>
  <Field.Group
    class={cn(
      'min-w-0 flex-1 flex-row flex-wrap items-center gap-x-4 gap-y-2 md:justify-end',
      tab === 'topology' ? 'basis-[50rem]' : 'basis-[42rem]'
    )}
  >
    {#if tab === 'topology'}
      <Field.Field orientation="horizontal" class="w-auto">
        <Switch
          id="topology-show-retired"
          size="sm"
          checked={filters.showRetired ?? false}
          onCheckedChange={(showRetired) => onChange({ showRetired })}
        />
        <Field.Label for="topology-show-retired">Show retired</Field.Label>
      </Field.Field>
    {/if}
    {@render filter('topology-status-filter', 'Status', filters.status, statuses, 'w-36', (value) =>
      onChange({ status: observabilityStatusOptions.find((option) => option === value) ?? 'all' })
    )}
    {@render filter('topology-provider-filter', 'Provider', filters.provider, providerOptions, 'w-44', (provider) =>
      onChange({ provider })
    )}
    {@render filter('topology-bucket-filter', 'Bucket', filters.bucket, bucketOptions, 'w-40', (bucket) =>
      onChange({ bucket })
    )}
  </Field.Group>
</div>
