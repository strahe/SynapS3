<script lang="ts">
  import { createQuery } from '@tanstack/svelte-query'
  import { toast } from 'svelte-sonner'
  import { errorMessage } from '@/lib/errors'
  import { ownerLabel } from '@/lib/s3-owner'
  import { mutations, queries } from '@/queries'
  import Banner from '$lib/components/app/Banner.svelte'
  import ReviewDetails from '$lib/components/app/ReviewDetails.svelte'
  import * as Alert from '$lib/components/ui/alert/index.js'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Dialog from '$lib/components/ui/dialog/index.js'
  import * as Field from '$lib/components/ui/field/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'
  import OwnerField from '../OwnerField.svelte'

  let { name, owner, onClose }: { name: string; owner: string | null; onClose: () => void } = $props()

  const users = createQuery(() => queries.s3Users())
  const update = mutations.updateBucketOwner()
  let choice = $state<string>()
  const selected = $derived(choice ?? owner ?? '')
  const bucketName = $derived(name)
  const transfer = $derived({ name: bucketName, owner, selected })
  let reviewed = $state.raw<typeof transfer | null>(null)
  const reviewing = $derived(reviewed === transfer)
  const currentLabel = $derived(ownerLabel(owner, users.data))
  const selectedLabel = $derived(ownerLabel(selected, users.data))
  const disabled = $derived(!selected || selected === owner || update.isPending)

  function submit() {
    if (disabled) return
    if (!reviewing) {
      reviewed = transfer
      return
    }
    update.mutate(
      { name, ownerAccessKey: selected },
      {
        onSuccess: () => {
          toast.success(`Owner of ${name} changed to ${selectedLabel}`)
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
  <Dialog.Content>
    <Dialog.Header>
      <Dialog.Title>
        {reviewing ? 'Review bucket owner' : owner ? 'Change bucket owner' : 'Assign bucket owner'}
      </Dialog.Title>
      <Dialog.Description>
        {reviewing
          ? 'Confirm the owner that will receive full control of this bucket.'
          : `Transfer full control of "${name}" to an existing S3 user.`}
      </Dialog.Description>
    </Dialog.Header>

    {#if reviewing}
      <ReviewDetails
        rows={[
          { id: 'bucket', label: 'Bucket', value: name, copyable: true },
          {
            id: 'current-owner',
            label: 'Current owner',
            value: owner ?? currentLabel,
            displayValue: currentLabel,
            maxLength: currentLabel.length,
            copyable: Boolean(owner),
          },
          {
            id: 'new-owner',
            label: 'New owner',
            value: selected,
            displayValue: selectedLabel,
            maxLength: selectedLabel.length,
            copyable: true,
          },
        ]}
      />
    {:else}
      {#if reviewed}
        <Banner tone="warning">
          {selected === owner
            ? 'The selected account already owns this bucket.'
            : 'The bucket owner changed. Review the transfer again.'}
        </Banner>
      {/if}
      <Field.Group>
        <OwnerField
          users={users.data ?? []}
          loading={users.isLoading}
          failed={users.isError}
          disabled={update.isPending}
          value={selected}
          onChange={(value) => {
            choice = value
            reviewed = null
          }}
        />
      </Field.Group>
    {/if}
    {#if update.error}
      <Alert.Root variant="destructive">
        <Alert.Description>{errorMessage(update.error, 'Could not update bucket owner')}</Alert.Description>
      </Alert.Root>
    {/if}

    <Dialog.Footer>
      <Button
        type="button"
        variant="outline"
        onclick={() => {
          if (reviewing) reviewed = null
          else onClose()
        }}
        disabled={update.isPending}
      >
        {reviewing ? 'Back' : 'Cancel'}
      </Button>
      <Button type="button" onclick={submit} {disabled}>
        {#if update.isPending}
          <Spinner data-icon="inline-start" />
        {/if}
        {reviewing ? 'Confirm owner' : 'Review'}
      </Button>
    </Dialog.Footer>
  </Dialog.Content>
</Dialog.Root>
