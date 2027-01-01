<script lang="ts">
  import CopyableValue from './CopyableValue.svelte'

  let { txHash, confirmedTxHash }: { txHash: string | null; confirmedTxHash: string | null } = $props()
</script>

{#snippet transaction(label: string, value: string)}
  <div class="flex min-w-0 flex-col gap-1">
    <dt class="text-muted-foreground">{label}</dt>
    <dd class="min-w-0">
      <CopyableValue {label} {value} monospace maxLength={32} />
    </dd>
  </div>
{/snippet}

{#if txHash || confirmedTxHash}
  <dl class="flex min-w-0 flex-col gap-2 text-xs">
    {#if txHash}
      {@render transaction('Submitted transaction', txHash)}
    {/if}
    {#if confirmedTxHash}
      {@render transaction('Confirmed transaction', confirmedTxHash)}
    {/if}
  </dl>
{/if}
