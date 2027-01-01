<script lang="ts">
  import SettingsSelect from '@/features/settings/SettingsSelect.svelte'
  import {
    copyPolicyOptions,
    minimumDurableCopiesChoiceNote,
    minimumDurableCopiesFixedCountNote,
    minimumDurableCopiesOptionLabel,
    minimumDurableCopiesOptions,
    minimumDurableCopiesWarning,
    replicaCountLabel,
    replicaTargetChoiceNote,
    replicaTargetLocked,
    replicaTargetLockNote,
    showsMinimumDurableCopiesWarning,
  } from '@/lib/bucket-copy-policy'
  import * as Alert from '$lib/components/ui/alert/index.js'
  import * as Field from '$lib/components/ui/field/index.js'
  import * as Select from '$lib/components/ui/select/index.js'

  let {
    target,
    minimum,
    currentTarget = 1,
    disabled,
    onTargetChange,
    onMinimumChange,
  }: {
    target: number | null
    minimum: string
    currentTarget?: number
    disabled: boolean
    onTargetChange: (value: string) => void
    onMinimumChange: (value: string) => void
  } = $props()

  const id = $props.id()
  const targets = $derived(
    copyPolicyOptions.map((count) => ({
      value: String(count),
      label: replicaCountLabel(count),
      disabled: replicaTargetLocked(count, currentTarget),
    }))
  )
  const minimums = $derived(
    minimumDurableCopiesOptions(target).map((count) => ({
      value: String(count),
      label: minimumDurableCopiesOptionLabel(count, target),
    }))
  )
</script>

<Field.Field data-disabled={disabled}>
  <Field.Label for="{id}-copies">Replicas</Field.Label>
  <Select.Root type="single" items={targets} bind:value={() => target?.toString() ?? '', onTargetChange} {disabled}>
    <Select.Trigger id="{id}-copies" class="w-full">
      <Select.Value />
    </Select.Trigger>
    <Select.Content>
      <Select.Group>
        {#each targets as item (item.value)}
          <Select.Item {...item}>{item.label}</Select.Item>
        {/each}
      </Select.Group>
    </Select.Content>
  </Select.Root>
  <Field.Description>
    {target === null
      ? 'The current runtime default is unavailable. Choose a replica count for this bucket.'
      : replicaTargetChoiceNote()}
  </Field.Description>
  {#if currentTarget > 1}
    <Field.Description>{replicaTargetLockNote()}</Field.Description>
  {/if}
</Field.Field>
<Field.Field data-disabled={disabled}>
  <Field.Label for="{id}-minimum">Release cache after</Field.Label>
  <SettingsSelect id="{id}-minimum" value={minimum} options={minimums} {disabled} onChange={onMinimumChange} />
  <Field.Description>
    {target !== null && Number(minimum) === target
      ? minimumDurableCopiesChoiceNote()
      : minimumDurableCopiesFixedCountNote()}
  </Field.Description>
  {#if showsMinimumDurableCopiesWarning(minimum, target)}
    <Alert.Root><Alert.Description>{minimumDurableCopiesWarning()}</Alert.Description></Alert.Root>
  {/if}
</Field.Field>
