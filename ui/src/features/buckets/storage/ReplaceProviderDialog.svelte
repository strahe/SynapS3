<script lang="ts">
  import { createQuery } from '@tanstack/svelte-query'
  import { APIError, type StorageDataSetSummary } from '@/api/client'
  import { errorMessage } from '@/lib/errors'
  import {
    replacementConfirmationDescription,
    replacementConfirmationSummary,
    replacementErrorMessage,
  } from '@/lib/provider-replacement'
  import { replicaLabel } from '@/lib/storage-status-labels'
  import { formatTokenAmount } from '@/lib/utils'
  import { requestID } from '@/lib/wallet-operations'
  import { mutations, queries } from '@/queries'
  import DangerActionAlertDialog from '$lib/components/app/DangerActionAlertDialog.svelte'
  import ProviderSelect from '$lib/components/app/ProviderSelect.svelte'
  import ReviewDetails, { type ReviewDetailRow } from '$lib/components/app/ReviewDetails.svelte'
  import WarmStoragePriceDetails from '$lib/components/app/WarmStoragePriceDetails.svelte'
  import * as Alert from '$lib/components/ui/alert/index.js'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Card from '$lib/components/ui/card/index.js'
  import * as Field from '$lib/components/ui/field/index.js'
  import * as Select from '$lib/components/ui/select/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'
  import ReplacementCandidateReview from './ReplacementCandidateReview.svelte'

  let {
    bucketName,
    dataSet,
    onClose,
  }: {
    bucketName: string
    dataSet: StorageDataSetSummary
    onClose: () => void
  } = $props()

  const modes = [
    { value: 'automatic', label: 'Choose automatically' },
    { value: 'manual', label: 'Choose a provider' },
  ]
  let mode = $state<'automatic' | 'manual'>('automatic')
  let inspectedID = $state('')
  let selection = $state.raw<{ id: string } | null>(null)
  let error = $state<string | null>(null)
  let submitting = false
  const start = mutations.startProviderReplacement()
  const prices = createQuery(() => queries.warmStoragePriceList(true))
  const candidates = createQuery(() =>
    queries.replacementProviderCandidates(bucketName, mode === 'manual' ? dataSet.id : null)
  )
  const price = $derived(prices.data)
  const fingerprint = $derived(price?.fingerprint)
  const inspected = $derived(candidates.data?.providers.find((provider) => provider.provider_id === inspectedID))
  const eligibleID = $derived(inspected?.manual_selectable ? inspected.provider_id : '')
  const offer = $derived(eligibleID ? { id: eligibleID } : null)
  const selectionExpired = $derived(selection !== null && selection !== offer)
  const providerID = $derived(selectionExpired ? '' : (selection?.id ?? ''))
  const canConfirm = $derived(
    price?.supported_token &&
      Boolean(fingerprint) &&
      !prices.isError &&
      !prices.isFetching &&
      (mode === 'automatic' || (candidates.isSuccess && Boolean(providerID)))
  )
  let request = $derived({ mode, providerID, fingerprint, clientRequestID: requestID('replace') })

  const rows = $derived.by(() => {
    const name = dataSet.provider_identity?.name?.trim()
    const details: ReviewDetailRow[] = [
      { id: 'replica', label: 'Replica', value: replicaLabel(dataSet.copy_index), monospace: false },
      {
        id: 'provider',
        label: 'Current provider',
        value: dataSet.provider_id,
        displayValue: name || (dataSet.provider_id ? `Registry ${dataSet.provider_id}` : '—'),
        copyable: true,
        monospace: !name,
      },
    ]
    if (dataSet.data_set_id) {
      details.push({
        id: 'scope',
        label: 'Data to copy',
        value: replacementConfirmationSummary(dataSet),
        monospace: false,
      })
    }
    return details
  })

  function changeMode(next: string) {
    if (next !== 'automatic' && next !== 'manual') return
    mode = next
    inspect('')
  }

  function inspect(id: string) {
    inspectedID = id
    if (!id || providerID !== id) selection = null
    error = null
  }

  function submit() {
    if (submitting || !canConfirm || !request.fingerprint) return
    submitting = true
    error = null
    start.mutate(
      {
        bucket: bucketName,
        dataSetID: dataSet.id,
        payload: {
          mode: request.mode,
          client_request_id: request.clientRequestID,
          price_list_fingerprint: request.fingerprint,
          ...(request.mode === 'manual' ? { provider_id: request.providerID.trim() } : {}),
        },
      },
      {
        onSuccess: onClose,
        onError: (cause) => {
          submitting = false
          if (cause instanceof APIError && cause.code === 'price_list_changed') {
            request = { ...request, clientRequestID: requestID('replace') }
            void prices.refetch()
            error = 'The price list changed. Review the new prices and type replace again.'
          } else {
            error = cause instanceof APIError ? replacementErrorMessage(cause) : errorMessage(cause)
          }
        },
      }
    )
  }
</script>

<DangerActionAlertDialog
  open
  onOpenChange={(open) => {
    if (!open && !submitting) onClose()
  }}
  title="Replace provider"
  description={replacementConfirmationDescription(dataSet)}
  confirmLabel="Replace provider"
  typedTarget="replace"
  confirmationResetKey={`${request.clientRequestID}:${prices.errorUpdatedAt}`}
  pending={start.isPending}
  confirmDisabled={!canConfirm}
  error={selectionExpired ? 'The selected provider is no longer available. Review its current details.' : error}
  contentClassName="flex w-[calc(100vw-2rem)] flex-col data-[size=default]:max-w-3xl data-[size=default]:sm:max-w-3xl"
  bodyClassName="flex min-h-48 flex-1 flex-col gap-4 overflow-y-auto p-px pr-2 *:shrink-0"
  onConfirm={submit}
>
  {#snippet confirmationNotice()}
    {#if price?.supported_token}
      <p class="text-xs text-muted-foreground">
        Storage rate: {formatTokenAmount(price.rates.storage_per_tib_per_month, 18, 'USDFC')} / TiB / month. Review the
        full price list before confirming.
      </p>
    {/if}
  {/snippet}

  <ReviewDetails {rows} />
  <Alert.Root>
    <Alert.Description>
      {dataSet.data_set_id
        ? 'Existing objects copy from another replica or from cache. If an object has neither, the old provider stays.'
        : 'Objects waiting for this replica use another replica or cache. Objects without either need attention.'}
    </Alert.Description>
  </Alert.Root>
  <Field.Group>
    <Field.Field data-disabled={start.isPending}>
      <Field.Label for="replacement-mode">New provider</Field.Label>
      <Select.Root type="single" items={modes} value={mode} onValueChange={changeMode} disabled={start.isPending}>
        <Select.Trigger id="replacement-mode" class="w-full"><Select.Value /></Select.Trigger>
        <Select.Content>
          <Select.Group>
            {#each modes as option (option.value)}
              <Select.Item value={option.value} label={option.label} />
            {/each}
          </Select.Group>
        </Select.Content>
      </Select.Root>
      {#if mode === 'automatic'}
        <Field.Description>Uses an available, FWSS approved provider this bucket has not used.</Field.Description>
      {/if}
    </Field.Field>
    {#if mode === 'manual'}
      <Field.Field data-disabled={start.isPending || candidates.isLoading}>
        <Field.Label for="replacement-provider">Provider to review</Field.Label>
        {#if candidates.isError}
          <Field.Description>Provider choices couldn’t be loaded. Try again.</Field.Description>
          <Button variant="outline" size="sm" disabled={candidates.isFetching} onclick={() => candidates.refetch()}>
            Retry
          </Button>
        {:else}
          <ProviderSelect
            id="replacement-provider"
            candidates={candidates.data?.providers ?? []}
            value={providerID}
            onInspect={inspect}
            disabled={start.isPending || candidates.isLoading}
          />
        {/if}
        {#if inspected}
          <ReplacementCandidateReview
            provider={inspected}
            selected={providerID === inspected.provider_id}
            pending={start.isPending || candidates.isError}
            supportedTokenAddress={price?.supported_token ? price.token : undefined}
            onSelect={() => (selection = offer)}
          />
        {/if}
      </Field.Field>
    {/if}
  </Field.Group>
  <Card.Root size="sm">
    <Card.Header
      ><Card.Title><h3>Warm Storage prices</h3></Card.Title></Card.Header
    >
    <Card.Content>
      {#if prices.isError}
        <p class="text-destructive">Prices could not be loaded. Retry before replacing this provider.</p>
      {:else if price}
        <WarmStoragePriceDetails {price} />
      {:else}
        <p class="text-muted-foreground">Loading current prices…</p>
      {/if}
    </Card.Content>
    <Card.Footer>
      <Button
        size="sm"
        variant="outline"
        disabled={start.isPending || prices.isFetching}
        onclick={() => prices.refetch()}
      >
        {#if prices.isFetching}
          <Spinner data-icon="inline-start" aria-hidden="true" />
        {/if}
        Refresh prices
      </Button>
    </Card.Footer>
  </Card.Root>
</DangerActionAlertDialog>
