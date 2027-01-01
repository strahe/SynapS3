<script lang="ts" generics="T extends string">
  import * as Select from '$lib/components/ui/select/index.js'

  let {
    id,
    value,
    options,
    disabled,
    invalid,
    onChange,
  }: {
    id?: string
    value: T
    options: readonly (T | { value: T; label: string })[]
    disabled?: boolean
    invalid?: boolean
    onChange: (value: T) => void
  } = $props()

  const items = $derived(
    options.map((option) => (typeof option === 'string' ? { value: option, label: option } : option))
  )

  function select(value: string) {
    const item = items.find((item) => item.value === value)
    if (item) onChange(item.value)
  }
</script>

<Select.Root type="single" {value} {items} {disabled} onValueChange={select}>
  <Select.Trigger {id} class="w-full" aria-invalid={invalid}>
    <Select.Value placeholder={value} />
  </Select.Trigger>
  <Select.Content>
    <Select.Group>
      {#each items as item (item.value)}
        <Select.Item value={item.value} label={item.label}>{item.label}</Select.Item>
      {/each}
    </Select.Group>
  </Select.Content>
</Select.Root>
