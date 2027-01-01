<script lang="ts">
  import { DashboardSpeed01Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import type { ProviderUploadSpeedEligibility, ProviderUploadSpeedTest } from '@/api/client'
  import { canTestProviderUploadSpeed, providerUploadSpeedUnavailableReason } from '@/lib/provider-upload-speed'
  import { Button } from '$lib/components/ui/button/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'
  import * as Tooltip from '$lib/components/ui/tooltip/index.js'

  let {
    provider,
    name,
    starting = false,
    compact = false,
    onTest,
  }: {
    provider?: ProviderUploadSpeedEligibility & { upload_speed_test?: ProviderUploadSpeedTest }
    name: string
    starting?: boolean
    compact?: boolean
    onTest: () => void
  } = $props()

  const reasonID = $props.id()
  const testing = $derived(starting || provider?.upload_speed_test?.state === 'testing')
  const disabled = $derived(testing || !canTestProviderUploadSpeed(provider))
  const reason = $derived(testing ? 'A test is already running.' : providerUploadSpeedUnavailableReason(provider))
  const unavailableGroup = $derived(
    disabled ? { tabindex: 0, 'aria-label': `Upload speed test unavailable for ${name}` } : {}
  )
</script>

{#snippet button()}
  <Button
    type="button"
    size={compact ? 'icon-xs' : 'sm'}
    variant={compact ? 'ghost' : 'outline'}
    {disabled}
    aria-label={compact ? `${testing ? 'Testing' : 'Test'} upload speed for ${name}` : undefined}
    aria-describedby={disabled && !compact ? reasonID : undefined}
    onclick={onTest}
  >
    {#if testing}
      <Spinner data-icon="inline-start" aria-hidden="true" />
    {:else}
      <HugeiconsIcon icon={DashboardSpeed01Icon} data-icon="inline-start" aria-hidden="true" />
    {/if}
    {#if !compact}
      {testing ? 'Testing upload speed…' : 'Test upload speed'}
    {/if}
  </Button>
{/snippet}

{#if compact}
  <Tooltip.Root>
    <Tooltip.Trigger onclick={(event) => event.stopPropagation()}>
      {#snippet child({ props })}
        <fieldset {...props} {...unavailableGroup} class="inline-flex">
          {@render button()}
        </fieldset>
      {/snippet}
    </Tooltip.Trigger>
    <Tooltip.Content role="tooltip">{reason ?? 'Test upload speed with 32 MiB'}</Tooltip.Content>
  </Tooltip.Root>
{:else}
  <div class="inline-flex flex-col gap-1">
    {@render button()}
    {#if disabled}
      <span id={reasonID} class="text-xs text-muted-foreground">{reason}</span>
    {/if}
  </div>
{/if}
