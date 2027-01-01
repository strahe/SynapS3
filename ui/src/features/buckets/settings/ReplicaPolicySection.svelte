<script lang="ts">
  import { toast } from 'svelte-sonner'
  import type { BucketDetail } from '@/api/client'
  import SettingsSection from '@/features/settings/SettingsSection.svelte'
  import {
    bucketCopyPolicySavedMessage,
    minimumDurableCopiesChoice,
    minimumDurableCopiesLabel,
    persistMinimumDurableCopies,
    replicaCountLabel,
    replicaTargetLocked,
    selectedTargetCopies,
  } from '@/lib/bucket-copy-policy'
  import { errorMessage } from '@/lib/errors'
  import { mutations } from '@/queries'
  import Banner from '$lib/components/app/Banner.svelte'
  import * as Alert from '$lib/components/ui/alert/index.js'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Field from '$lib/components/ui/field/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'
  import ReplicaPolicyFields from '../ReplicaPolicyFields.svelte'

  let { bucket, readFailed }: { bucket: BucketDetail; readFailed: boolean } = $props()

  const update = mutations.updateBucketCopyPolicy()
  let targetInput = $state<number>()
  let minimumInput = $state.raw<{ choice: 'all' | number; previous: number }>()
  const target = $derived(targetInput ?? bucket.default_copies)
  const currentMinimum = $derived(minimumDurableCopiesChoice(bucket.minimum_durable_copies, bucket.default_copies))
  const choice = $derived(minimumInput?.choice ?? currentMinimum)
  const minimum = $derived(String(choice === 'all' ? target : Math.min(choice, target)))
  const nextMinimum = $derived(persistMinimumDurableCopies(minimum, bucket.minimum_durable_copies, target))
  const locked = $derived(replicaTargetLocked(target, bucket.default_copies))
  const conflict = $derived(
    minimumInput !== undefined && minimumInput.previous !== bucket.minimum_durable_copies && nextMinimum !== undefined
  )
  const changed = $derived(target !== bucket.default_copies || nextMinimum !== undefined)
  const readOnly = $derived(readFailed || update.isPending)
  const disabled = $derived(!changed || locked || conflict || readOnly)

  function clearDraft() {
    targetInput = undefined
    minimumInput = undefined
  }

  $effect(() => {
    if (!changed && !update.isPending) clearDraft()
  })

  function changeTarget(value: string) {
    const next = selectedTargetCopies(value)
    if (next === null || replicaTargetLocked(next, bucket.default_copies)) return
    targetInput = next === bucket.default_copies ? undefined : next
    if (typeof minimumInput?.choice === 'number' && next <= minimumInput.choice) {
      minimumInput = { ...minimumInput, choice: 'all' }
    }
    update.reset()
  }

  function changeMinimum(value: string) {
    const next = minimumDurableCopiesChoice(Number(value), target)
    minimumInput = next === currentMinimum ? undefined : { choice: next, previous: bucket.minimum_durable_copies }
    update.reset()
  }

  function save() {
    if (disabled) return
    const defaultCopies = target === bucket.default_copies ? undefined : target
    update.mutate(
      {
        name: bucket.name,
        policy: {
          default_copies: defaultCopies,
          minimum_durable_copies: defaultCopies === undefined && nextMinimum === target ? null : nextMinimum,
        },
      },
      {
        onSuccess: () => {
          clearDraft()
          toast.success(bucketCopyPolicySavedMessage())
        },
      }
    )
  }
</script>

<SettingsSection title="Replica policy">
  {#snippet action()}
    <Button size="sm" onclick={save} {disabled}>
      {#if update.isPending}
        <Spinner data-icon="inline-start" />
      {/if}
      Save
    </Button>
  {/snippet}
  <Field.Group class="max-w-xl">
    {#if locked}
      <Banner tone="warning">
        The replica target changed. Select at least {replicaCountLabel(bucket.default_copies)} to save.
      </Banner>
    {:else if conflict}
      <Banner tone="warning">
        Cache release changed to {minimumDurableCopiesLabel(bucket)}. Review your selection before saving.
        <Button size="sm" variant="outline" onclick={() => changeMinimum(minimum)}>Keep my selection</Button>
      </Banner>
    {/if}
    <ReplicaPolicyFields
      {target}
      {minimum}
      currentTarget={bucket.default_copies}
      disabled={readOnly}
      onTargetChange={changeTarget}
      onMinimumChange={changeMinimum}
    />
    {#if update.error}
      <Alert.Root variant="destructive">
        <Alert.Description>{errorMessage(update.error, 'Could not update replica policy')}</Alert.Description>
      </Alert.Root>
    {/if}
  </Field.Group>
</SettingsSection>
