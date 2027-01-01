<script lang="ts">
  import { Alert02Icon, InformationCircleIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import type { SettingsData } from '@/api/client'
  import StatusBadge from '$lib/components/app/StatusBadge.svelte'
  import { buttonVariants } from '$lib/components/ui/button/index.js'
  import { Checkbox } from '$lib/components/ui/checkbox/index.js'
  import * as Field from '$lib/components/ui/field/index.js'
  import { Input } from '$lib/components/ui/input/index.js'
  import * as Tooltip from '$lib/components/ui/tooltip/index.js'
  import type { Setting, SettingEdit } from './fields'
  import SettingsSelect from './SettingsSelect.svelte'

  let {
    data,
    field,
    label,
    value,
    empty = false,
    options,
    error,
    onChange,
  }: {
    data: SettingsData
    field: string
    label?: string
    value: string | boolean | number
    empty?: boolean
    options?: Setting['options']
    error?: string
    onChange?: (value: string | boolean | number, prefix?: SettingEdit) => SettingEdit | undefined
  } = $props()

  let prefix = $state.raw<SettingEdit>()
  const id = $props.id()
  const meta = $derived(data.metadata[field])
  const text = $derived(meta?.label ?? label ?? field)
  const credential = $derived(field === data.manual.filecoin_private_key.field)
  const env = $derived(data.env_managed[field] || (credential ? data.manual.filecoin_private_key.env : undefined))
  const disabled = $derived(!!env || (!!onChange && !data.writable))
  const invalid = $derived(!!error || (empty && typeof value === 'number'))
</script>

<Field.Field class="min-w-0" data-invalid={invalid} data-disabled={disabled}>
  <div class="flex min-h-5 flex-wrap items-center justify-between gap-1">
    <div class="flex min-w-0 items-center gap-1">
      {#if credential}
        <Field.Title>{text}</Field.Title>
      {:else}
        <Field.Label for={id}>{text}</Field.Label>
      {/if}
      {#if meta}
        <Tooltip.Root>
          <Tooltip.Trigger
            type="button"
            class={buttonVariants({ variant: 'ghost', size: 'icon-xs' })}
            aria-label="Field info"
          >
            <HugeiconsIcon icon={InformationCircleIcon} aria-hidden="true" />
          </Tooltip.Trigger>
          <Tooltip.Content class="max-w-xs">
            <div class="flex flex-col gap-1 wrap-anywhere">
              {meta.description}
              {#if meta.env}
                <code>{meta.env}</code>
              {/if}
            </div>
          </Tooltip.Content>
        </Tooltip.Root>
      {/if}
    </div>
    {#if credential}
      <StatusBadge tone={value ? 'success' : 'warning'}>{value ? 'Configured' : 'Missing'}</StatusBadge>
    {:else if env}
      <StatusBadge tone="warning" class="max-w-full">
        <HugeiconsIcon icon={Alert02Icon} data-icon="inline-start" aria-hidden="true" />
        <span class="truncate">{env}</span>
      </StatusBadge>
    {/if}
  </div>
  {#if !credential}
    {#if !onChange}
      <Input {id} readonly value={String(value)} />
    {:else if typeof value === 'boolean'}
      <div class="flex min-h-7 items-center gap-2">
        <Checkbox {id} checked={value} {disabled} aria-invalid={invalid} aria-label={text} onCheckedChange={onChange} />
        <Field.Label for={id}>Enabled</Field.Label>
      </div>
    {:else if options && typeof value === 'string'}
      <SettingsSelect {id} {value} {options} {disabled} {invalid} {onChange} />
    {:else}
      <Input
        {id}
        value={empty ? '' : (prefix?.value ?? value)}
        {disabled}
        required={typeof value === 'number'}
        type={typeof value === 'number' ? 'number' : 'text'}
        aria-invalid={invalid}
        aria-describedby={error ? `${id}-error` : undefined}
        oninput={(event) => {
          const raw = event.currentTarget.value
          prefix = onChange?.(typeof value === 'number' && raw !== '' ? Number(raw) : raw, prefix)
        }}
        onkeydown={(event) => {
          if (event.key === 'Enter' && !event.isComposing) prefix = undefined
        }}
        onblur={() => (prefix = undefined)}
      />
    {/if}
  {/if}
  {#if env}
    <Field.Description class="wrap-anywhere">Overridden by {env}</Field.Description>
  {:else if credential}
    <Field.Description class="wrap-anywhere">
      {#if !value && meta?.editable === false}
        Set {field} in {data.config_path}{meta.env ? ` or set ${meta.env}` : ''}, then restart SynapS3.
      {:else}
        <code>{data.config_path}</code>
      {/if}
    </Field.Description>
  {/if}
  {#if error}
    <Field.Error id={`${id}-error`}>{error}</Field.Error>
  {/if}
</Field.Field>
