<script lang="ts">
  import { User02Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import type { BucketDetail, S3User } from '@/api/client'
  import SettingsSection from '@/features/settings/SettingsSection.svelte'
  import { bucketEncryptionLabel } from '@/lib/bucket-encryption'
  import { providerSelectionStrategyLabel, versioningStatusLabel } from '@/lib/display-labels'
  import { ownerLabel } from '@/lib/s3-owner'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import DetailField from '$lib/components/app/DetailField.svelte'
  import DetailGrid from '$lib/components/app/DetailGrid.svelte'
  import RelativeTime from '$lib/components/app/RelativeTime.svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import BucketOwnerDialog from './BucketOwnerDialog.svelte'
  import ReplicaPolicySection from './ReplicaPolicySection.svelte'

  let { bucket, users, readFailed }: { bucket: BucketDetail; users: S3User[]; readFailed: boolean } = $props()

  const owner = $derived(bucket.owner_access_key)
  const label = $derived(ownerLabel(owner, users))
  let ownerOpen = $state(false)
</script>

<div class="flex min-w-0 max-w-3xl flex-col gap-6">
  <SettingsSection title="General">
    <DetailGrid>
      <DetailField label="Name"><CopyableValue label="Bucket" value={bucket.name} /></DetailField>
      <DetailField label="Versioning">{versioningStatusLabel(bucket.versioning_status)}</DetailField>
      <DetailField label="Provider preference">
        {providerSelectionStrategyLabel(bucket.provider_selection_strategy)}
      </DetailField>
      <DetailField label="Encryption">{bucketEncryptionLabel(bucket.encrypted)}</DetailField>
      <DetailField label="Created"><RelativeTime value={bucket.created_at} /></DetailField>
      <DetailField label="Updated"><RelativeTime value={bucket.updated_at} /></DetailField>
    </DetailGrid>
  </SettingsSection>
  <SettingsSection title="Owner">
    {#snippet action()}
      <Button variant="outline" size="sm" onclick={() => (ownerOpen = true)}>
        <HugeiconsIcon icon={User02Icon} data-icon="inline-start" />
        {owner ? 'Change owner' : 'Assign owner'}
      </Button>
    {/snippet}
    <div class="flex min-w-0 flex-col gap-1 text-sm">
      {#if owner}
        <CopyableValue label="Owner" value={owner} displayValue={label} maxLength={label.length} />
      {:else}
        <span class="text-muted-foreground">{label}</span>
      {/if}
      <span class="text-muted-foreground">The owner has full control of this bucket through the S3 API.</span>
    </div>
  </SettingsSection>
  <ReplicaPolicySection {bucket} {readFailed} />
</div>

{#if ownerOpen}
  <BucketOwnerDialog name={bucket.name} {owner} onClose={() => (ownerOpen = false)} />
{/if}
