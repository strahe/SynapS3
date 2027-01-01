<script lang="ts">
  import { createQuery } from '@tanstack/svelte-query'
  import { tick } from 'svelte'
  import { toast } from 'svelte-sonner'
  import type { ProviderSelectionStrategy } from '@/api/client'
  import { navigate } from '@/app/router.svelte'
  import SettingsSelect from '@/features/settings/SettingsSelect.svelte'
  import { clampMinimumDurableCopiesValue, selectedTargetCopies } from '@/lib/bucket-copy-policy'
  import {
    bucketEncryptionChoice,
    bucketEncryptionChoiceNote,
    bucketEncryptionWarning,
    bucketEncryptionWarningTitle,
  } from '@/lib/bucket-encryption'
  import { providerSelectionStrategyLabel } from '@/lib/display-labels'
  import { errorMessage } from '@/lib/errors'
  import { mutations, queries } from '@/queries'
  import Banner from '$lib/components/app/Banner.svelte'
  import ObjectFeeEstimate from '$lib/components/app/ObjectFeeEstimate.svelte'
  import * as Alert from '$lib/components/ui/alert/index.js'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Dialog from '$lib/components/ui/dialog/index.js'
  import * as Field from '$lib/components/ui/field/index.js'
  import { Input } from '$lib/components/ui/input/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'
  import { Switch } from '$lib/components/ui/switch/index.js'
  import OwnerField from './OwnerField.svelte'
  import ReplicaPolicyFields from './ReplicaPolicyFields.svelte'

  let { onClose }: { onClose: () => void } = $props()

  const users = createQuery(() => queries.s3Users())
  const settings = createQuery(() => queries.settings())
  const create = mutations.createBucket()
  const strategies: ProviderSelectionStrategy[] = ['distribution', 'speed']
  const preferences = strategies.map((value) => ({ value, label: providerSelectionStrategyLabel(value) }))

  let bucketName = $state('')
  let owner = $state('')
  let preference = $state<ProviderSelectionStrategy>('distribution')
  let targetOverride = $state<string | null>(null)
  let minimumOverride = $state<string | null>(null)
  let encryptionOverride = $state<boolean | null>(null)
  let missing = $state<'name' | 'owner' | null>(null)

  const name = $derived(bucketName.trim())
  const nameError = $derived(missing === 'name' && !name)
  const target = $derived(
    selectedTargetCopies(targetOverride ?? settings.data?.runtime_filecoin_default_copies?.toString() ?? '')
  )
  const minimum = $derived(minimumOverride ?? target?.toString() ?? '')
  const encrypted = $derived(bucketEncryptionChoice(encryptionOverride, settings.data?.runtime_encrypt_new_buckets))
  const encryptionError = $derived(encrypted === undefined && settings.isError)
  const pending = $derived(create.isPending)

  function changeTarget(value: string) {
    targetOverride = value
    if (minimumOverride !== null) {
      minimumOverride = clampMinimumDurableCopiesValue(minimumOverride, selectedTargetCopies(value))
    }
  }

  async function submit(event: SubmitEvent & { currentTarget: HTMLFormElement }) {
    event.preventDefault()
    if (pending || users.isLoading || encrypted === undefined) return
    missing = !name ? 'name' : !owner ? 'owner' : null
    if (missing) {
      const form = event.currentTarget
      await tick()
      form.querySelector<HTMLElement>('[aria-invalid="true"]')?.focus()
      return
    }
    create.mutate(
      {
        name,
        owner_access_key: owner,
        default_copies: target,
        minimum_durable_copies: selectedTargetCopies(minimum),
        provider_selection_strategy: preference,
        encrypted,
      },
      {
        onSuccess: (bucket) => {
          onClose()
          toast.success(`Bucket ${bucket.name} created`)
          navigate('/buckets/' + encodeURIComponent(bucket.name))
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
  <Dialog.Content class="max-h-[calc(100dvh-2rem)] overflow-y-auto sm:max-w-lg">
    <Dialog.Header>
      <Dialog.Title>Create bucket</Dialog.Title>
      <Dialog.Description>
        Choose the bucket's owner and how many Filecoin replicas new uploads keep.
      </Dialog.Description>
    </Dialog.Header>
    <form class="flex min-w-0 flex-col gap-4" onsubmit={submit}>
      <Field.Group>
        <Field.Field data-invalid={nameError} data-disabled={pending}>
          <Field.Label for="bucket-name">Bucket name</Field.Label>
          <Input
            id="bucket-name"
            bind:value={bucketName}
            placeholder="my-bucket"
            disabled={pending}
            aria-invalid={nameError}
          />
          {#if nameError}
            <Field.Error>Bucket name is required</Field.Error>
          {/if}
        </Field.Field>
        <OwnerField
          users={users.data ?? []}
          loading={users.isLoading}
          failed={users.isError}
          disabled={pending}
          value={owner}
          requiredError={missing === 'owner' && !owner}
          onChange={(value) => (owner = value)}
        />
        <ReplicaPolicyFields
          {target}
          {minimum}
          disabled={pending}
          onTargetChange={changeTarget}
          onMinimumChange={(value) => (minimumOverride = value)}
        />
        <Field.Field data-disabled={pending}>
          <Field.Label for="bucket-provider-preference">Provider preference</Field.Label>
          <SettingsSelect
            id="bucket-provider-preference"
            value={preference}
            options={preferences}
            onChange={(value) => (preference = value)}
            disabled={pending}
          />
          <Field.Description>
            {preference === 'speed'
              ? 'Prefers the fastest measured providers.'
              : 'Spreads new data sets across the least-used providers.'}
            This can't be changed later.
          </Field.Description>
        </Field.Field>
        <Field.Field
          orientation="horizontal"
          data-invalid={encryptionError}
          data-disabled={pending || encrypted === undefined}
        >
          <Switch
            id="bucket-encryption"
            checked={encrypted === true}
            onCheckedChange={(value) => (encryptionOverride = value)}
            aria-invalid={encryptionError}
            disabled={pending || encrypted === undefined}
          />
          <Field.Content>
            <Field.Label for="bucket-encryption">Encrypt objects</Field.Label>
            <Field.Description>{bucketEncryptionChoiceNote(encrypted === true)}</Field.Description>
            {#if encryptionError}
              <Field.Error>
                Could not load the default encryption setting.
                <Button
                  type="button"
                  variant="link"
                  size="sm"
                  disabled={settings.isFetching}
                  onclick={() => settings.refetch()}
                >
                  Retry
                </Button>
              </Field.Error>
            {/if}
          </Field.Content>
        </Field.Field>
      </Field.Group>
      {#if encrypted === false}
        <Banner tone="warning" title={bucketEncryptionWarningTitle()}>{bucketEncryptionWarning()}</Banner>
      {/if}
      <ObjectFeeEstimate copies={target} />
      <Banner tone="info" title="Storage preparation">
        You can create this bucket while provider tests run. Uploads become available when storage is ready.
      </Banner>
      {#if create.error}
        <Alert.Root variant="destructive">
          <Alert.Description>{errorMessage(create.error, 'Could not create bucket')}</Alert.Description>
        </Alert.Root>
      {/if}
      <Dialog.Footer>
        <Button type="button" variant="outline" onclick={onClose} disabled={pending}>Cancel</Button>
        <Button type="submit" disabled={pending || users.isLoading || encrypted === undefined}>
          {#if pending}
            <Spinner data-icon="inline-start" />
          {/if}
          Create
        </Button>
      </Dialog.Footer>
    </form>
  </Dialog.Content>
</Dialog.Root>
