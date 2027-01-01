<script lang="ts">
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'
  import * as Field from '$lib/components/ui/field/index.js'
  import { Input } from '$lib/components/ui/input/index.js'

  let {
    label,
    value,
    copy = false,
    mono = false,
  }: {
    label: string
    value: string
    copy?: boolean
    mono?: boolean
  } = $props()
  const id = $props.id()
</script>

<Field.Field class="min-w-0">
  {#if copy}
    <Field.Title>{label}</Field.Title>
    <CopyableValue {label} {value} monospace={mono} maxLength={36} />
  {:else}
    <Field.Label for={id}>{label}</Field.Label>
    <Input {id} readonly {value} />
  {/if}
</Field.Field>
