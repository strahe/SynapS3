<script lang="ts">
  import { internalRootOwnerAccessKey, type S3User } from '@/api/client'
  import { s3UserLabel, s3UserRoleLabel } from '@/lib/s3-owner'
  import * as Select from '$lib/components/ui/select/index.js'

  let {
    id,
    value,
    disabled,
    invalid,
    users,
    onChange,
  }: {
    id: string
    value: string | undefined
    disabled?: boolean
    invalid?: boolean
    users: readonly Pick<S3User, 'access_key' | 'name' | 'role'>[]
    onChange: (value: string) => void
  } = $props()

  const items = $derived.by(() => {
    const owners = users.map((user) => ({
      value: user.access_key,
      label: `${s3UserLabel(user)} (${s3UserRoleLabel(user.role)})`,
    }))
    if (value && value !== internalRootOwnerAccessKey && !owners.some((owner) => owner.value === value)) {
      owners.push({ value, label: value })
    }
    owners.push({ value: internalRootOwnerAccessKey, label: 'Internal root' })
    return owners
  })
</script>

<Select.Root type="single" {items} value={value ?? ''} {disabled} onValueChange={onChange}>
  <Select.Trigger {id} class="min-w-0 w-full" aria-invalid={invalid}>
    <Select.Value placeholder="Select owner" class="truncate" />
  </Select.Trigger>
  <Select.Content class="max-w-[calc(100vw-2rem)]">
    <Select.Group>
      {#each items as owner (owner.value)}
        <Select.Item value={owner.value} label={owner.label}>
          <span class="min-w-0 break-all whitespace-normal">{owner.label}</span>
        </Select.Item>
      {/each}
    </Select.Group>
  </Select.Content>
</Select.Root>
