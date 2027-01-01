<script lang="ts">
  import type { S3User } from '@/api/client'
  import BucketOwnerSelect from '$lib/components/app/BucketOwnerSelect.svelte'
  import * as Field from '$lib/components/ui/field/index.js'

  let {
    users,
    loading,
    failed,
    disabled,
    value,
    requiredError = false,
    onChange,
  }: {
    users: S3User[]
    loading: boolean
    failed: boolean
    disabled: boolean
    value: string
    requiredError?: boolean
    onChange: (value: string) => void
  } = $props()

  const id = $props.id()
</script>

<Field.Field data-invalid={requiredError || failed} data-disabled={disabled || loading}>
  <Field.Label for={id}>Owner</Field.Label>
  <BucketOwnerSelect {id} {value} {users} {onChange} disabled={disabled || loading} invalid={requiredError || failed} />
  {#if !users.length && !loading && !failed}
    <Field.Description>No S3 users yet. Internal root can be used as fallback owner.</Field.Description>
  {/if}
  {#if requiredError}
    <Field.Error>Bucket owner is required</Field.Error>
  {/if}
  {#if failed}
    <Field.Error>Could not load S3 users.</Field.Error>
  {/if}
</Field.Field>
