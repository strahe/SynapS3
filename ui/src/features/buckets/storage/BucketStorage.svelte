<script lang="ts">
  import { Alert02Icon, InformationCircleIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import type { BucketDetail } from '@/api/client'
  import { navigate, route } from '@/app/router.svelte'
  import { normalizeBucketRouteSearch } from '@/lib/bucket-route-search'
  import {
    bucketStorageHealthAffectedVersionsLabel,
    bucketStorageHealthLabel,
    bucketStorageHealthObservationLabel,
    bucketStorageHealthStatusTone,
    bucketStorageHealthTitle,
  } from '@/lib/bucket-storage-health'
  import { formatNumber } from '@/lib/utils'
  import DetailField from '$lib/components/app/DetailField.svelte'
  import DetailGrid from '$lib/components/app/DetailGrid.svelte'
  import DetailTextDialog from '$lib/components/app/DetailTextDialog.svelte'
  import RelativeTime from '$lib/components/app/RelativeTime.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Card from '$lib/components/ui/card/index.js'
  import BucketDataSets from './BucketDataSets.svelte'
  import ProviderReplacements from './ProviderReplacements.svelte'
  import StorageRiskView from './StorageRiskView.svelte'

  let { bucket }: { bucket: BucketDetail } = $props()

  const search = $derived(normalizeBucketRouteSearch(route.search))
  const health = $derived(bucket.storage_health)
  const observation = $derived(bucketStorageHealthObservationLabel(health))
  let healthError = $state<string | null>(null)

  function reviewVersions(dataSetID?: number) {
    navigate(route.pathname, { tab: 'storage', risk: true, risk_dataset: dataSetID?.toString() })
  }
</script>

{#if search.risk}
  <StorageRiskView {bucket} {search} />
{:else}
  <div class="flex min-w-0 flex-col gap-6">
    <Card.Root size="sm">
      <Card.Header>
        <Card.Title>Storage health</Card.Title>
        <Card.Action title={bucketStorageHealthTitle(health)}>
          <StatusBadge tone={bucketStorageHealthStatusTone(health)}>{bucketStorageHealthLabel(health)}</StatusBadge>
        </Card.Action>
      </Card.Header>
      <Card.Content class="flex flex-col gap-4">
        <DetailGrid>
          <DetailField label="Versions at risk">{bucketStorageHealthAffectedVersionsLabel(health)}</DetailField>
          <DetailField label="Data sets with issues">{formatNumber(health.abnormal_data_sets)}</DetailField>
          <DetailField label="Last checked">
            {#if health.last_checked_at}
              <RelativeTime value={health.last_checked_at} />
              {#if observation !== 'Fresh'}
                · {observation}
              {/if}
            {:else}
              {observation}
            {/if}
          </DetailField>
        </DetailGrid>
        {#if health.last_error}
          <Button variant="outline" size="sm" class="w-fit" onclick={() => (healthError = health.last_error ?? null)}>
            <HugeiconsIcon icon={InformationCircleIcon} data-icon="inline-start" aria-hidden="true" />
            Error details
          </Button>
        {:else if health.affected_versions_capped > 0}
          <Button variant="outline" size="sm" class="w-fit" onclick={() => reviewVersions()}>
            <HugeiconsIcon icon={Alert02Icon} data-icon="inline-start" aria-hidden="true" />
            Review affected versions
          </Button>
        {/if}
      </Card.Content>
    </Card.Root>
    <ProviderReplacements replacements={bucket.replacements ?? []} dataSets={bucket.data_sets ?? []} />
    <BucketDataSets bucketName={bucket.name} dataSets={bucket.data_sets ?? []} onReview={reviewVersions} />
    <DetailTextDialog title="Storage health error" text={healthError} onClose={() => (healthError = null)} />
  </div>
{/if}
