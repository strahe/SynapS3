<script lang="ts">
  import { Alert02Icon, FloppyDiskIcon, RefreshCwIcon, Undo02Icon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { createQuery } from '@tanstack/svelte-query'
  import { getAbortSignal, tick, untrack } from 'svelte'
  import { toast } from 'svelte-sonner'
  import { api, type FilecoinReadinessData, type FilecoinReadinessPreflightPayload } from '@/api/client'
  import { formatValidationMessage, settingsErrorMessage } from '@/api/errors'
  import { navigate, route } from '@/app/router.svelte'
  import { errorMessage } from '@/lib/errors'
  import { buildFilecoinPreflightPayload, filecoinPreflightPayloadKey } from '@/lib/filecoin-readiness'
  import { collectSettingsRiskChanges, type SettingsRiskChange } from '@/lib/risk-confirmation'
  import { buildSettingsPayload } from '@/lib/settings-payload'
  import {
    settingsRuntimeRestartBannerVisible,
    settingsSavedBannerVisible,
    settingsSetupBannerVisible,
  } from '@/lib/settings-status'
  import {
    activeSettingsValidationErrors,
    type SettingsValidationDraft,
    settingsValidationKey,
  } from '@/lib/settings-validation'
  import { mutations, queries } from '@/queries'
  import Banner from '$lib/components/app/Banner.svelte'
  import PageError from '$lib/components/app/PageError.svelte'
  import PageHeader from '$lib/components/app/PageHeader.svelte'
  import PageLoading from '$lib/components/app/PageLoading.svelte'
  import { Button } from '$lib/components/ui/button/index.js'
  import * as Field from '$lib/components/ui/field/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'
  import * as Tabs from '$lib/components/ui/tabs/index.js'
  import { cn } from '$lib/utils'
  import FilecoinPreflight from './FilecoinPreflight.svelte'
  import { editSettings, editsAfterSave, runtimeFields, type Setting, type SettingEdit, tabs } from './fields'
  import RiskReview from './RiskReview.svelte'
  import SettingsField from './SettingsField.svelte'
  import SettingsSection from './SettingsSection.svelte'
  import SettingsValueField from './SettingsValueField.svelte'

  const settings = createQuery(() => queries.settings())
  const update = mutations.updateSettings()
  const data = $derived(settings.data)
  const activeTab = $derived(tabs.find((tab) => tab.value === route.search.tab)?.value ?? 's3-api')
  let edits = $state.raw<SettingEdit[]>([])
  let saving = $state(false)
  const activeEdits = $derived.by(() => {
    if (!data || saving || settings.error) return edits
    const changed = edits.filter(
      ({ setting, initial, value }) =>
        !Object.hasOwn(data.env_managed, setting.field) && value !== initial && value !== setting.read(data.config)
    )
    const policy =
      changed.find(({ setting }) => setting.field === 'cache.eviction_policy')?.value ??
      data.config.cache.eviction_policy
    return policy === 'lru'
      ? changed
      : changed.filter(({ setting, value }) => value !== '' || !setting.field.startsWith('cache.lru_'))
  })
  const form = $derived.by(() => {
    if (!data) return
    const config = $state.snapshot(data.config)
    for (const { setting, value } of activeEdits) setting.change(config, value)
    return config
  })
  const dirty = $derived(activeEdits.length > 0)
  const payload = $derived(data && form && dirty ? buildSettingsPayload(form, data.config, data.env_managed) : null)
  const canSave = $derived(data?.writable && payload && Object.keys(payload).length > 0 && !saving)
  const saveError = $derived(
    update.error ? `Could not save settings. ${settingsErrorMessage(update.error, data?.metadata)}` : undefined
  )
  const conflicts = $derived.by(() => {
    if (!data) return []
    return activeEdits.flatMap(({ setting, initial, value }) => {
      const current = setting.read(data.config)
      return current === initial ? [] : [{ field: setting.field, from: String(current), to: String(value) }]
    })
  })
  const reviewKey = $derived.by(() => {
    if (!data?.writable || !payload) return null
    const changesEndpoint = payload.filecoin?.network !== undefined || payload.filecoin?.rpc_url !== undefined
    const { network, rpc_url } = data.config.filecoin
    return JSON.stringify([payload, conflicts, changesEndpoint && [network, rpc_url]])
  })
  let review = $state.raw<{ key: string; changes: SettingsRiskChange[] } | null>(null)

  $effect(() => {
    if (saving) return
    if (activeEdits.length !== edits.length) edits = activeEdits
    if (review && review.key !== reviewKey) review = null
  })

  const emptyNumbers = $derived(activeEdits.filter(({ initial, value }) => typeof initial === 'number' && value === ''))
  const payloadKey = $derived(emptyNumbers.length ? null : settingsValidationKey(data?.writable, form, payload))
  let validation = $state.raw<SettingsValidationDraft | null>(null)
  const errors = $derived(
    Object.fromEntries(
      activeSettingsValidationErrors(data?.validation_errors ?? [], validation, payloadKey).map(
        ({ field, message }) => [field, formatValidationMessage(message)]
      )
    )
  )
  const preflightPayload = $derived(
    data && form && !emptyNumbers.some(({ setting }) => setting.field.startsWith('filecoin.'))
      ? buildFilecoinPreflightPayload(form.filecoin, data.env_managed)
      : null
  )
  const preflightKey = $derived(
    data?.writable && preflightPayload ? filecoinPreflightPayloadKey(preflightPayload) : null
  )
  let check = $derived<{ key: string | null; payload?: FilecoinReadinessPreflightPayload }>({ key: preflightKey })
  let preflight = $state.raw<{ data?: FilecoinReadinessData; error: Error | null }>()
  const checking = $derived(!!check.payload && !preflight)

  $effect(() => {
    const key = payloadKey
    const draft = untrack(() => payload)
    if (!key || !draft) {
      validation = null
      return
    }
    const signal = getAbortSignal()
    const timer = window.setTimeout(async () => {
      try {
        const result = await api.validateSettings(draft, signal)
        if (!signal.aborted) validation = { payloadKey: key, validation_errors: result.validation_errors ?? [] }
      } catch {
        if (!signal.aborted) validation = null
      }
    }, 300)
    return () => window.clearTimeout(timer)
  })

  $effect(() => {
    const { payload } = check
    if (!payload) {
      preflight = undefined
      return
    }
    const signal = getAbortSignal()
    void api.preflightFilecoin(payload, signal).then(
      (data) => {
        if (!signal.aborted) preflight = { data, error: null }
      },
      (error: Error) => {
        if (!signal.aborted) preflight = { error }
      }
    )
  })

  function checkFilecoin() {
    if (!preflightKey || !preflightPayload || checking) return
    preflight = undefined
    check = { key: preflightKey, payload: preflightPayload }
  }

  function attention(field: string) {
    return !!(errors[field] || data?.env_managed[field])
  }

  function selectTab(tab: string) {
    navigate('/settings', { tab }, { replace: true })
  }

  function change(setting: Setting, value: string | number | boolean, prefix?: SettingEdit) {
    if (!data?.writable || !form || Object.hasOwn(data.env_managed, setting.field)) return
    if (setting.options || typeof value === 'boolean') {
      edits = editSettings(activeEdits, form, setting, value, data)
      return
    }
    const previous = prefix ?? activeEdits.find((edit) => edit.setting === setting)
    const current = setting.read(data.config)
    const initial = previous?.initial ?? current
    const edit = { setting, initial, value }
    edits = [...activeEdits.filter((item) => item.setting !== setting), edit]
    if (initial !== current && (value === initial || value === current)) return edit
  }

  function discard() {
    if (saving) return
    edits = []
    update.reset()
    validation = null
    check = { key: preflightKey }
  }

  function save() {
    const next = payload
    if (!canSave || !next || (review && review.key !== reviewKey)) return
    const submitted = activeEdits
    saving = true
    update.mutate(next, {
      onSettled: (saved) => {
        saving = false
        if (!saved) return
        edits = editsAfterSave(edits, submitted, saved.config)
        review = null
        if (!edits.length) validation = null
        toast.success('Settings saved')
      },
    })
  }

  async function submit(event: SubmitEvent & { currentTarget: HTMLFormElement }) {
    event.preventDefault()
    if (!canSave || !data || !form || !reviewKey || review) return
    update.reset()
    const invalid = event.currentTarget.querySelector<HTMLInputElement>('input:invalid')
    if (invalid) {
      const tab = invalid.closest<HTMLElement>('[data-settings-tab]')?.dataset.settingsTab
      if (tab && tab !== activeTab) {
        selectTab(tab)
        await tick()
      }
      invalid.reportValidity()
      return
    }
    const changes = collectSettingsRiskChanges(data.config, form, data.env_managed, data.metadata, conflicts)
    if (changes.length) review = { changes, key: reviewKey }
    else save()
  }
</script>

<form class="flex min-w-0 flex-col gap-6 p-6" novalidate onsubmit={submit}>
  <PageHeader title="Settings">
    {#snippet actions()}
      {#if data && !settings.error}
        {#if dirty}
          <span class="text-xs text-muted-foreground">Unsaved changes</span>
          <Button variant="outline" size="sm" onclick={discard} disabled={saving}>
            <HugeiconsIcon icon={Undo02Icon} data-icon="inline-start" aria-hidden="true" />
            Discard
          </Button>
        {/if}
        <Button type="submit" size="sm" disabled={!canSave}>
          {#if saving}
            <Spinner data-icon="inline-start" aria-hidden="true" />
          {:else}
            <HugeiconsIcon icon={FloppyDiskIcon} data-icon="inline-start" aria-hidden="true" />
          {/if}
          Save
        </Button>
      {/if}
    {/snippet}
  </PageHeader>

  {#if settings.error}
    <PageError
      title="Could not load settings"
      description={errorMessage(settings.error)}
      onRetry={() => settings.refetch()}
      retrying={settings.isFetching}
    />
  {:else if !data || !form}
    <PageLoading />
  {:else}
    {#if settingsSetupBannerVisible(data)}
      <Banner tone="warning">Setup mode is active. Save settings here, then restart the service.</Banner>
    {/if}
    {#if settingsRuntimeRestartBannerVisible(data)}
      <Banner tone="warning">Settings are valid. Restart SynapS3 to enable the full dashboard.</Banner>
    {/if}
    {#if !data.writable}
      <Banner tone="danger">Settings changes cannot be saved because the configuration is read-only.</Banner>
    {/if}
    {#if settingsSavedBannerVisible(data)}
      <Banner tone="success">Settings were saved. Restart SynapS3 to apply runtime changes.</Banner>
    {/if}
    {#if conflicts.length && !saving}
      <Banner tone="warning">Settings changed while you were editing. Review the current values before saving.</Banner>
    {/if}
    {#if saveError && !review}
      <Banner tone="danger">{saveError}</Banner>
    {/if}
    <Tabs.Root value={activeTab} onValueChange={selectTab} class="min-w-0 gap-4">
      <Tabs.List class="max-w-full justify-start overflow-x-auto">
        {#each tabs as tab (tab.value)}
          {const warning = $derived(
            tab.fields.some(({ field }) => attention(field)) ||
              (tab.value === 'filecoin' &&
                (!data.secrets.filecoin_private_key_configured || attention('filecoin.private_key'))) ||
              (tab.value === 'runtime' && runtimeFields.some(attention))
          )}
          <Tabs.Trigger value={tab.value}>
            {tab.label}
            {#if warning}
              <HugeiconsIcon icon={Alert02Icon} data-icon="inline-end" aria-label={`${tab.label} needs attention`} />
            {/if}
          </Tabs.Trigger>
        {/each}
      </Tabs.List>
      {#each tabs as tab (tab.value)}
        <Tabs.Content value={tab.value} data-settings-tab={tab.value}>
          <SettingsSection action={tab.value === 'filecoin' ? checkSettings : undefined}>
            {#if tab.value === 'filecoin' && check.payload}
              <FilecoinPreflight data={preflight?.data} pending={checking} error={preflight?.error ?? null} />
            {/if}
            <Field.Group class={cn('grid md:grid-cols-2', tab.value === 'workers' && 'xl:grid-cols-3')}>
              {#if tab.value === 'filecoin'}
                <SettingsField
                  {data}
                  field={data.manual.filecoin_private_key.field}
                  label="Filecoin private key"
                  value={data.manual.filecoin_private_key.configured}
                />
              {:else if tab.value === 'runtime'}
                {const database = $derived(data.manual.database)}
                <div class="min-w-0 md:col-span-2">
                  <SettingsValueField label="Config file" value={data.config_path} copy mono />
                </div>
                <SettingsField {data} field="database.driver" label="Database driver" value={database.driver} />
                <SettingsField
                  {data}
                  field="database.dsn"
                  label="Database connection"
                  value={database.dsn_configured ? 'Configured' : 'Missing'}
                />
                <SettingsField
                  {data}
                  field="database.max_idle_conns"
                  label="Database connections"
                  value={`${database.max_idle_conns}/${database.max_open_conns}`}
                />
                <SettingsField
                  {data}
                  field="admin.addr"
                  label="Admin address"
                  value={data.manual.admin.addr_configured ? 'Configured' : 'Missing'}
                />
              {/if}
              {#each tab.fields as setting (setting.field)}
                {#if !setting.field.startsWith('cache.lru_') || form.cache.eviction_policy === 'lru'}
                  <SettingsField
                    {data}
                    field={setting.field}
                    label={setting.label}
                    options={setting.options}
                    value={setting.read(form)}
                    empty={activeEdits.some((edit) => edit.setting === setting && edit.value === '')}
                    error={errors[setting.field]}
                    onChange={(value, prefix) => change(setting, value, prefix)}
                  />
                {/if}
              {/each}
            </Field.Group>
          </SettingsSection>
        </Tabs.Content>
      {/each}
    </Tabs.Root>
    <RiskReview
      changes={review?.changes ?? []}
      metadata={data.metadata}
      pending={saving}
      error={saveError}
      onCancel={() => (review = null)}
      onConfirm={() => review && save()}
    />
  {/if}
</form>

{#snippet checkSettings()}
  <Button size="sm" variant="outline" disabled={!preflightKey || checking} onclick={checkFilecoin}>
    {#if checking}
      <Spinner data-icon="inline-start" aria-hidden="true" />
    {:else}
      <HugeiconsIcon icon={RefreshCwIcon} data-icon="inline-start" aria-hidden="true" />
    {/if}
    Check settings
  </Button>
{/snippet}
