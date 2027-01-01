<script lang="ts" module>
  import type { Snippet } from 'svelte'

  export interface DangerActionAlertDialogProps {
    open: boolean
    onOpenChange: (open: boolean) => void
    title: string | Snippet
    description: string | Snippet
    confirmLabel: string
    onConfirm: () => void
    pending?: boolean
    allowPendingClose?: boolean
    confirmDisabled?: boolean
    error?: string | null
    typedTarget?: string
    confirmationResetKey?: string
    typedTargetLabel?: string
    contentClassName?: string
    bodyClassName?: string
    confirmationNotice?: Snippet
    children?: Snippet
  }
</script>

<script lang="ts">
  import { confirmationMatches } from '@/lib/risk-confirmation'
  import * as Alert from '$lib/components/ui/alert/index.js'
  import * as AlertDialog from '$lib/components/ui/alert-dialog/index.js'
  import * as Field from '$lib/components/ui/field/index.js'
  import { Input } from '$lib/components/ui/input/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'
  import * as Tooltip from '$lib/components/ui/tooltip/index.js'
  import { cn } from '$lib/utils'

  let {
    open,
    onOpenChange,
    title,
    description,
    confirmLabel,
    onConfirm,
    pending = false,
    allowPendingClose = false,
    confirmDisabled = false,
    error,
    typedTarget,
    confirmationResetKey,
    typedTargetLabel = 'Type to confirm',
    contentClassName,
    bodyClassName,
    confirmationNotice,
    children,
  }: DangerActionAlertDialogProps = $props()

  const inputID = $props.id()
  let confirmation = $derived({ open, typedTarget, confirmationResetKey, text: '' })
  const matches = $derived(
    typedTarget === undefined || (typedTarget.length > 0 && confirmationMatches(confirmation.text, typedTarget))
  )
  const invalid = $derived(Boolean(confirmation.text) && !matches)
  const canConfirm = $derived(open && !pending && !confirmDisabled && matches)
  const locked = $derived(pending && !allowPendingClose)

  function focusConfirmation(control: HTMLElement) {
    if (!open || pending) return
    const frame = requestAnimationFrame(() => control.focus())
    return () => cancelAnimationFrame(frame)
  }
</script>

<AlertDialog.Root bind:open={() => open, onOpenChange}>
  <AlertDialog.Content
    escapeKeydownBehavior={locked ? 'ignore' : 'close'}
    class={cn('max-h-[90dvh] w-[calc(100%-2rem)] overflow-y-auto', contentClassName)}
    onOpenAutoFocus={(event) => {
      if (!pending) event.preventDefault()
    }}
  >
    <AlertDialog.Header>
      <AlertDialog.Title>
        {#if typeof title === 'string'}
          {title}
        {:else}
          {@render title()}
        {/if}
      </AlertDialog.Title>
      <AlertDialog.Description>
        {#if typeof description === 'string'}
          {description}
        {:else}
          {@render description()}
        {/if}
      </AlertDialog.Description>
    </AlertDialog.Header>
    <Tooltip.Provider>
      {#if bodyClassName}
        <div class={bodyClassName}>{@render children?.()}</div>
      {:else}
        {@render children?.()}
      {/if}
      {@render confirmationNotice?.()}
    </Tooltip.Provider>
    {#if typedTarget !== undefined}
      <Field.Group>
        <Field.Field data-invalid={invalid} data-disabled={pending}>
          <Field.Label for={inputID}>
            {typedTargetLabel} <span class="font-mono font-semibold">{typedTarget}</span>
          </Field.Label>
          <Input
            id={inputID}
            {@attach focusConfirmation}
            value={confirmation.text}
            oninput={(event) => {
              confirmation = { ...confirmation, text: event.currentTarget.value }
            }}
            disabled={pending}
            aria-invalid={invalid}
            autocomplete="off"
          />
        </Field.Field>
      </Field.Group>
    {/if}
    {#if error}
      <Alert.Root variant="destructive">
        <Alert.Description class="wrap-anywhere">{error}</Alert.Description>
      </Alert.Root>
    {/if}
    <AlertDialog.Footer>
      <AlertDialog.Cancel type="button" disabled={locked} {@attach typedTarget === undefined && focusConfirmation}>
        Cancel
      </AlertDialog.Cancel>
      <AlertDialog.Action
        type="button"
        variant="destructive"
        disabled={!canConfirm}
        onclick={() => {
          if (canConfirm) onConfirm()
        }}
      >
        {#if pending}
          <Spinner data-icon="inline-start" aria-hidden="true" />
        {/if}
        {confirmLabel}
      </AlertDialog.Action>
    </AlertDialog.Footer>
  </AlertDialog.Content>
</AlertDialog.Root>
