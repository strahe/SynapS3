<script lang="ts">
  import { Tick02Icon, UnfoldMoreIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import type { ReplacementProviderCandidate } from '@/api/client'
  import {
    providerCandidateDisabledReason,
    providerCandidateLabel,
    providerCandidateMatches,
    providerCandidateNote,
    providerCandidateRegistryLine,
  } from '@/lib/provider-replacement'
  import { Button } from '$lib/components/ui/button/index.js'
  import { Input } from '$lib/components/ui/input/index.js'
  import * as Popover from '$lib/components/ui/popover/index.js'
  import { cn } from '$lib/utils'

  let {
    id,
    candidates,
    value,
    onInspect,
    disabled = false,
  }: {
    id?: string
    candidates: ReplacementProviderCandidate[]
    value: string
    onInspect: (providerID: string) => void
    disabled?: boolean
  } = $props()

  let open = $state(false)
  let query = $state('')
  const matches = $derived(candidates.filter((candidate) => providerCandidateMatches(candidate, query)))
  const selected = $derived(candidates.find((candidate) => candidate.provider_id === value))

  function setOpen(next: boolean) {
    open = next
    if (!next) query = ''
  }
</script>

<Popover.Root {open} onOpenChange={setOpen}>
  <Popover.Trigger {id} {disabled}>
    {#snippet child({ props })}
      <Button {...props} variant="outline" role="combobox" aria-expanded={open} class="w-full justify-between">
        <span class={cn('truncate', !selected && 'text-muted-foreground')}>
          {selected ? providerCandidateLabel(selected) : 'Review a provider'}
        </span>
        <HugeiconsIcon icon={UnfoldMoreIcon} data-icon="inline-end" aria-hidden="true" />
      </Button>
    {/snippet}
  </Popover.Trigger>
  <Popover.Content
    align="start"
    aria-label="Review a provider"
    class="max-h-(--bits-popover-content-available-height) w-(--bits-popover-anchor-width) gap-2 p-2"
  >
    <Input
      bind:value={query}
      aria-label="Search by name or ID"
      placeholder="Search by name or ID"
      autocomplete="off"
      class="shrink-0"
    />
    <div class="min-h-0 max-h-64 overflow-y-auto overscroll-contain">
      {#each matches as candidate (candidate.provider_id)}
        {const disabledReason = $derived(providerCandidateDisabledReason(candidate))}
        {const note = $derived(providerCandidateNote(candidate))}
        {const registryLine = $derived(providerCandidateRegistryLine(candidate))}
        <Button
          variant="ghost"
          class="h-auto w-full items-start justify-start gap-2 py-2"
          onclick={() => {
            onInspect(candidate.provider_id)
            setOpen(false)
          }}
        >
          <HugeiconsIcon
            icon={Tick02Icon}
            data-icon="inline-start"
            aria-hidden="true"
            class={cn(candidate.provider_id !== value && 'invisible')}
          />
          <span class="min-w-0 flex-1 text-left">
            <span class="block truncate">{providerCandidateLabel(candidate)}</span>
            {#if registryLine}
              <span class="block truncate text-muted-foreground">{registryLine}</span>
            {/if}
            {#if !candidate.provider_profile}
              <span class="block truncate text-muted-foreground">Registry details not collected yet</span>
            {/if}
            {#if disabledReason || note}
              <span
                class={cn(
                  'block truncate',
                  !disabledReason && candidate.creation_refused_at ? 'text-status-warning' : 'text-muted-foreground'
                )}
              >
                {disabledReason ?? note}
              </span>
            {/if}
          </span>
        </Button>
      {:else}
        <p class="px-2 py-6 text-center text-muted-foreground">No provider matches that search.</p>
      {/each}
    </div>
  </Popover.Content>
</Popover.Root>
