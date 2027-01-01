<script lang="ts">
  import { toast } from 'svelte-sonner'
  import type { S3User, S3UserRole } from '@/api/client'
  import SettingsSelect from '@/features/settings/SettingsSelect.svelte'
  import { errorMessage } from '@/lib/errors'
  import { s3UserLabel, s3UserRoleDescription, s3UserRoleLabel } from '@/lib/s3-owner'
  import { mutations } from '@/queries'
  import ReviewDetails from '$lib/components/app/ReviewDetails.svelte'
  import * as Alert from '$lib/components/ui/alert/index.js'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Dialog from '$lib/components/ui/dialog/index.js'
  import * as Field from '$lib/components/ui/field/index.js'
  import { Input } from '$lib/components/ui/input/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'
  import { getUserCredentials } from './credentials.svelte'

  let {
    user,
    onClose,
  }: {
    user?: S3User
    onClose: () => void
  } = $props()

  const roles: S3UserRole[] = ['user', 'userplus', 'admin']
  const roleOptions = roles.map((value) => ({ value, label: s3UserRoleLabel(value) }))
  const credentials = getUserCredentials()
  const create = credentials.create
  const update = mutations.updateS3User()
  const pending = $derived(user ? update.isPending : credentials.creating)
  const error = $derived(user ? update.error : create.error)

  let name = $derived(user?.name ?? '')
  let role = $derived<S3UserRole>(user?.role ?? 'user')
  let reviewing = $state(false)
  const trimmedName = $derived(name.trim())
  const nameChanged = $derived(user && trimmedName !== user.name)
  const roleChanged = $derived(user && role !== user.role)
  const needsReview = $derived(user ? roleChanged : role === 'admin')
  const canSubmit = $derived(!pending && (!user || nameChanged || roleChanged))
  const title = $derived.by(() => {
    if (reviewing) return user ? 'Review S3 user changes' : 'Review admin S3 user'
    return user ? 'Edit S3 user' : 'Create S3 user'
  })
  const submitLabel = $derived.by(() => {
    if (reviewing) return user ? 'Confirm changes' : 'Create admin user'
    if (needsReview) return 'Review'
    return user ? 'Save' : 'Create user'
  })

  function submit() {
    if (!canSubmit) return
    if (needsReview && !reviewing) {
      reviewing = true
      return
    }
    if (!user) {
      credentials.creating = true
      create.mutate(
        { name: trimmedName, role },
        {
          onSettled: (next) => {
            credentials.creating = false
            if (!next) return
            credentials.result = next
            create.reset()
            onClose()
          },
        }
      )
      return
    }
    const accessKey = user.access_key
    update.mutate(
      { accessKey, ...(nameChanged ? { name: trimmedName } : {}), ...(roleChanged ? { role } : {}) },
      {
        onSuccess: () => {
          toast.success(`S3 user ${s3UserLabel({ access_key: accessKey, name: trimmedName })} updated`)
          onClose()
        },
      }
    )
  }
</script>

<Dialog.Root
  open
  onOpenChange={(open) => {
    if (!open) onClose()
  }}
>
  <Dialog.Content
    showCloseButton={!pending}
    escapeKeydownBehavior={pending ? 'ignore' : 'close'}
    interactOutsideBehavior={pending ? 'ignore' : 'close'}
  >
    <Dialog.Header>
      <Dialog.Title>{title}</Dialog.Title>
      <Dialog.Description>
        {#if reviewing && role === 'admin'}
          Admin users can administer S3 API operations and access all buckets.
        {:else if user}
          Changing the name does not affect bucket ownership. The role controls S3 access.
        {:else}
          Add an optional name and select a role. The secret is shown once.
        {/if}
      </Dialog.Description>
    </Dialog.Header>

    {#if reviewing}
      {#if user}
        <ReviewDetails
          rows={[
            { id: 'access-key', label: 'Access key', value: user.access_key, copyable: true },
            ...(nameChanged ? [{ id: 'name', label: 'Name', value: trimmedName || 'None' }] : []),
            { id: 'current-role', label: 'Current role', value: s3UserRoleLabel(user.role) },
            { id: 'new-role', label: 'New role', value: s3UserRoleLabel(role) },
          ]}
        />
      {:else}
        <ReviewDetails
          rows={[
            { id: 'name', label: 'Name', value: trimmedName || 'None' },
            { id: 'role', label: 'Role', value: s3UserRoleLabel(role) },
            { id: 'access', label: 'Access', value: 'All buckets and S3 administration' },
          ]}
        />
      {/if}
    {:else}
      <Field.Group>
        <Field.Field data-disabled={pending}>
          <Field.Label for="s3-user-name">Name</Field.Label>
          <Input id="s3-user-name" bind:value={name} disabled={pending} placeholder="Optional name" />
          <Field.Description>
            {user ? 'Leave blank to show the access key.' : 'Names must be unique. You can add one later.'}
          </Field.Description>
        </Field.Field>
        <Field.Field data-disabled={pending}>
          <Field.Label for="s3-user-role">Role</Field.Label>
          <SettingsSelect
            id="s3-user-role"
            value={role}
            disabled={pending}
            options={roleOptions}
            onChange={(value) => (role = value)}
          />
          <Field.Description>{s3UserRoleDescription(role)}</Field.Description>
        </Field.Field>
      </Field.Group>
    {/if}
    {#if error}
      <Alert.Root variant="destructive">
        <Alert.Description>
          {errorMessage(error, user ? 'Could not update S3 user' : 'Could not create S3 user')}
        </Alert.Description>
      </Alert.Root>
    {/if}

    <Dialog.Footer>
      <Button
        type="button"
        variant="outline"
        onclick={() => {
          if (reviewing) reviewing = false
          else onClose()
        }}
        disabled={pending}
      >
        {reviewing ? 'Back' : 'Cancel'}
      </Button>
      <Button type="button" disabled={!canSubmit} onclick={submit}>
        {#if pending}
          <Spinner data-icon="inline-start" />
        {/if}
        {submitLabel}
      </Button>
    </Dialog.Footer>
  </Dialog.Content>
</Dialog.Root>
