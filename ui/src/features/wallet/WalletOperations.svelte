<script lang="ts">
  import { createQuery } from '@tanstack/svelte-query'
  import type { WalletOperationStatus } from '@/api/client'
  import { walletOperationStatusLabel, walletOperationTypeLabel } from '@/lib/display-labels'
  import { errorMessage } from '@/lib/errors'
  import type { StatusTone } from '@/lib/status'
  import { maxWalletHistory } from '@/lib/wallet-operation-events'
  import { baseUnitsToDecimal, walletOperationDetail } from '@/lib/wallet-operations'
  import { queries } from '@/queries'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import DataTableFrame from '$lib/components/app/DataTableFrame.svelte'
  import DetailTextDialog from '$lib/components/app/DetailTextDialog.svelte'
  import PageError from '$lib/components/app/PageError.svelte'
  import RelativeTime from '$lib/components/app/RelativeTime.svelte'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import TableSkeleton from '$lib/components/app/TableSkeleton.svelte'
  import { tableHeaderRowClassName } from '$lib/components/app/table'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Card from '$lib/components/ui/card/index.js'
  import * as Table from '$lib/components/ui/table/index.js'
  import { formatTokenAmount } from '$lib/utils'

  let { decimals, enabled }: { decimals: number; enabled: boolean } = $props()
  const tones: Record<WalletOperationStatus, StatusTone> = {
    confirmed: 'success',
    pending: 'warning',
    running: 'warning',
    submitted: 'warning',
    failed: 'danger',
    unknown: 'info',
  }
  let limit = $state(10)
  const nextLimit = $derived([20, 50, maxWalletHistory].find((count) => count > limit))
  const history = createQuery(() => ({ ...queries.walletOperations(limit), enabled }))
  const operations = $derived(history.data?.operations ?? [])
</script>

{#if enabled}
  <Card.Root>
    <Card.Header><Card.Title>Operations</Card.Title></Card.Header>
    <Card.Content class="flex min-w-0 flex-col gap-3">
      {#if history.error}
        {const message = $derived(errorMessage(history.error))}
        <PageError
          title={history.isRefetchError ? 'Could not refresh wallet operations' : 'Could not load wallet operations'}
          description={history.isRefetchError ? `History may be out of date. ${message}` : message}
          onRetry={() => history.refetch()}
          retrying={history.isFetching}
        />
      {/if}
      {#if history.isLoading}
        <TableSkeleton rows={3} />
      {:else if history.data && !operations.length}
        <p class="text-muted-foreground">No wallet operations yet.</p>
      {:else if operations.length}
        <DataTableFrame>
          <Table.Root class="min-w-[47.5rem]">
            <Table.Header>
              <Table.Row class={tableHeaderRowClassName}>
                {#each ['Type', 'Status', 'Amount', 'Transaction', 'Details', 'Updated'] as label (label)}
                  <Table.Head class="px-4">{label}</Table.Head>
                {/each}
              </Table.Row>
            </Table.Header>
            <Table.Body>
              {#each operations as operation (operation.id)}
                {const detail = $derived(walletOperationDetail(operation))}
                <Table.Row>
                  <Table.Cell class="px-4">{walletOperationTypeLabel(operation.type)}</Table.Cell>
                  <Table.Cell class="px-4">
                    <StatusBadge tone={tones[operation.status]}>
                      {walletOperationStatusLabel(operation.status)}
                    </StatusBadge>
                  </Table.Cell>
                  <Table.Cell class="px-4 tabular-nums">
                    {#if operation.type === 'approve'}
                      —
                    {:else}
                      <span title={`${baseUnitsToDecimal(operation.amount, decimals)} USDFC`}>
                        {formatTokenAmount(operation.amount, decimals, 'USDFC')}
                      </span>
                    {/if}
                  </Table.Cell>
                  <Table.Cell class="px-4">
                    {#if operation.tx_hash}
                      <CopyableValue label="Transaction hash" value={operation.tx_hash} monospace maxLength={24} />
                    {:else}
                      —
                    {/if}
                  </Table.Cell>
                  <Table.Cell class="px-4">
                    {#if detail}
                      {#key operation.last_error ? 'error' : operation.status}
                        <!-- biome-ignore lint/style/useConst: Event handlers reassign this state. -->
                        {let open = $state(false)}
                        <Button
                          variant="link"
                          size="sm"
                          class="max-w-80 justify-start px-0"
                          onclick={() => (open = true)}
                        >
                          <span class="truncate">{detail}</span>
                        </Button>
                        {#if open}
                          <DetailTextDialog title="Operation details" text={detail} onClose={() => (open = false)} />
                        {/if}
                      {/key}
                    {:else}
                      —
                    {/if}
                  </Table.Cell>
                  <Table.Cell class="px-4"><RelativeTime value={operation.updated_at} /></Table.Cell>
                </Table.Row>
              {/each}
            </Table.Body>
          </Table.Root>
        </DataTableFrame>
        {#if nextLimit && operations.length >= limit}
          <Button variant="outline" size="sm" class="self-center" onclick={() => (limit = nextLimit)}>Show more</Button>
        {/if}
      {/if}
    </Card.Content>
  </Card.Root>
{/if}
