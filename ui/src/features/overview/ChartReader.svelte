<script lang="ts" generics="Row">
  let {
    label,
    rows,
    describe,
  }: {
    label: string
    rows: readonly Row[]
    describe: (row: Row) => string
  } = $props()

  let index = $state(0)
  const current = $derived(Math.min(index, rows.length - 1))
  const row = $derived(rows[current])
  const description = $derived(row === undefined ? '' : describe(row))
</script>

{#if rows.length}
  <input
    type="range"
    min="0"
    max={rows.length - 1}
    value={current}
    oninput={(event) => {
      index = event.currentTarget.valueAsNumber
    }}
    aria-label={label}
    aria-valuetext={description}
    class="peer sr-only"
  />
  <span
    class="pointer-events-none absolute inset-x-2 top-1 z-10 mx-auto hidden w-fit rounded-md border bg-popover px-2 py-1 text-xs text-popover-foreground tabular-nums shadow-sm peer-focus-visible:block"
  >
    {description}
  </span>
{/if}
