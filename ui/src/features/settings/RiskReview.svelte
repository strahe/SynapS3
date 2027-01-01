<script lang="ts">
  import type { SettingsData } from '@/api/client'
  import {
    classifySettingsRisk,
    type SettingsRiskChange,
    settingsRiskNeedsStrongConfirmation,
  } from '@/lib/risk-confirmation'
  import DangerActionAlertDialog from '$lib/components/app/DangerActionAlertDialog.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'

  let {
    changes,
    metadata,
    pending,
    error,
    onCancel,
    onConfirm,
  }: {
    changes: SettingsRiskChange[]
    metadata: SettingsData['metadata']
    pending: boolean
    error?: string
    onCancel: () => void
    onConfirm: () => void
  } = $props()

  const strong = $derived(settingsRiskNeedsStrongConfirmation(changes))
</script>

<DangerActionAlertDialog
  open={changes.length > 0}
  onOpenChange={(open) => {
    if (!open && !pending) onCancel()
  }}
  title={strong ? 'Save high-risk settings' : 'Save reviewed settings'}
  description={strong
    ? 'Review these high-risk settings before saving. Type SAVE to confirm. Changes are written to the config file and may require a restart.'
    : 'Review these settings before saving. Changes are written to the config file and may require a restart.'}
  confirmLabel="Save settings"
  typedTarget={strong ? 'SAVE' : undefined}
  contentClassName="data-[size=default]:sm:max-w-2xl"
  bodyClassName="max-h-[48dvh] min-w-0 overflow-y-auto rounded-md border divide-y"
  {pending}
  {error}
  {onConfirm}
>
  {#each changes as change (change.field)}
    {const highRisk = $derived(classifySettingsRisk(change) === 'strong')}
    {const description = $derived(metadata[change.field]?.description)}
    <section class="flex min-w-0 flex-col gap-2 p-3 text-xs/relaxed">
      <div class="flex flex-wrap items-center gap-2">
        <h3 class="font-medium">{change.label}</h3>
        <StatusBadge tone={highRisk ? 'danger' : 'warning'}>
          {highRisk ? 'Strong confirmation' : 'Review'}
        </StatusBadge>
      </div>
      {#if change.label !== change.field}
        <code class="wrap-anywhere text-muted-foreground">{change.field}</code>
      {/if}
      {#if description}
        <p class="wrap-anywhere text-muted-foreground">{description}</p>
      {/if}
      <p class="wrap-anywhere">{change.reason}</p>
      <dl class="grid min-w-0 gap-2 sm:grid-cols-2">
        {#each [
          { label: 'From', value: change.from },
          { label: 'To', value: change.to },
        ] as item (item.label)}
          <div class="flex min-w-0 flex-col gap-1">
            <dt class="text-muted-foreground">{item.label}</dt>
            <dd class="rounded-md bg-muted px-2 py-1 font-mono wrap-anywhere">{item.value || '(empty)'}</dd>
          </div>
        {/each}
      </dl>
    </section>
  {/each}
</DangerActionAlertDialog>
