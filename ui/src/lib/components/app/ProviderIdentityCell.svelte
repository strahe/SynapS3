<script lang="ts">
  import { InformationCircleIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import type { ProviderIdentity } from '@/api/client'
  import { href } from '@/app/router.svelte'
  import { providerDisplayName } from '@/lib/provider-display'
  import { cn } from '@/lib/utils'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Popover from '$lib/components/ui/popover/index.js'
  import * as Tooltip from '$lib/components/ui/tooltip/index.js'
  import CopyableValue from './CopyableValue.svelte'

  let { providerID, identity }: { providerID?: string; identity?: ProviderIdentity } = $props()
  let open = $state(false)
  const registryID = $derived(identity?.registry_provider_id || providerID)
  const label = $derived(registryID ? providerDisplayName(registryID, identity?.name) : identity?.name?.trim() || '—')
  const fields = $derived([
    ['Registry provider ID', registryID],
    ['Actor ID', identity?.filecoin_actor_id],
    ['Filecoin address', identity?.filecoin_address],
    ['EVM service provider', identity?.service_provider_address],
    ['Payee address', identity?.payee_address],
    ['Service URL', identity?.service_url],
    ['Location', identity?.location],
    ['Description', identity?.description],
  ] as const)
  const extras = $derived(Object.entries(identity?.extra_capabilities ?? {}).sort(([a], [b]) => a.localeCompare(b)))
</script>

<div class="flex min-w-0 items-center gap-1.5">
  {#if registryID}
    <a
      href={href('/storage-topology', { provider: registryID })}
      class={cn('block min-w-0 max-w-44 truncate font-medium hover:underline', !identity && 'font-mono text-xs')}
      title={label}
    >
      {label}
    </a>
  {:else}
    <span class="max-w-44 truncate">{label}</span>
  {/if}
  {#if identity}
    <Popover.Root bind:open>
      <Tooltip.Root disabled={open}>
        <Tooltip.Trigger>
          {#snippet child({ props })}
            <Popover.Trigger {...props}>
              {#snippet child({ props: trigger })}
                <Button
                  {...trigger}
                  type="button"
                  variant="ghost"
                  size="icon-xs"
                  aria-label={`Provider details for ${label}`}
                >
                  <HugeiconsIcon icon={InformationCircleIcon} data-icon="inline-start" aria-hidden="true" />
                </Button>
              {/snippet}
            </Popover.Trigger>
          {/snippet}
        </Tooltip.Trigger>
        <Tooltip.Content role="tooltip">Provider details</Tooltip.Content>
      </Tooltip.Root>
      <Popover.Content
        side="top"
        onCloseAutoFocus={(event) => event.preventDefault()}
        class="max-h-[min(calc(100vh-2rem),32rem)] w-max max-w-[min(calc(100vw-2rem),36rem)] overflow-y-auto"
      >
        <div class="flex w-full select-text flex-col gap-3 whitespace-normal">
          <div class="font-medium">{label}</div>
          <dl class="grid grid-cols-1 gap-x-3 gap-y-2 text-xs sm:grid-cols-[9rem_minmax(0,1fr)]">
            {#each fields as [field, value] (field)}
              {#if value}
                <dt class="text-muted-foreground">{field}</dt>
                <dd><CopyableValue label={field} {value} monospace maxLength={32} /></dd>
              {/if}
            {/each}
            {#each extras as [name, value] (name)}
              <dt class="text-muted-foreground">{name}</dt>
              <dd><CopyableValue label={name} {value} monospace maxLength={32} /></dd>
            {/each}
          </dl>
        </div>
      </Popover.Content>
    </Popover.Root>
  {/if}
</div>
