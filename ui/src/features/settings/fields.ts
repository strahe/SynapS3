import type { SettingsData, SettingsEditableConfig } from '@/api/client'
import { settingsOptions } from '@/lib/display-labels'

type Value = string | number | boolean
type Option = { value: string; label: string }

export interface Setting {
  field: string
  label: string
  options?: Option[]
  read: (config: SettingsEditableConfig) => Value
  change: (config: SettingsEditableConfig, value: Value) => void
}

export interface SettingEdit {
  setting: Setting
  initial: Value
  value: Value
}

function section<T extends object>(prefix: string, get: (config: SettingsEditableConfig) => T) {
  return function field<K extends keyof T & string>(
    key: K,
    label: string,
    choices?: string[] | Record<string, string>
  ) {
    const field = `${prefix}.${key}`
    const options = Array.isArray(choices)
      ? settingsOptions(field, choices)
      : choices && Object.entries(choices).map(([value, label]) => ({ value, label }))
    return {
      field,
      label,
      options,
      read: (config: SettingsEditableConfig) => get(config)[key],
      change(config: SettingsEditableConfig, value: Value) {
        const target = get(config)
        if (typeof target[key] !== typeof value) return
        if (options && !options.some((option) => option.value === value)) return
        Object.assign(target, { [key]: value })
      },
    }
  }
}

const s3 = section('s3', (config) => config.s3)
const server = section('server', (config) => config.server)
const tls = section('server.tls', (config) => config.server.tls)
const filecoin = section('filecoin', (config) => config.filecoin)
const speed = section('filecoin.upload_speed_test', (config) => config.filecoin.upload_speed_test)
const observability = section('filecoin.observability', (config) => config.filecoin.observability)
const cache = section('cache', (config) => config.cache)
const tasks = section('worker.tasks', (config) => config.worker.tasks)
const logging = section('logging', (config) => config.logging)
const access = section('logging.s3_access', (config) => config.logging.s3_access)
const levels = ['debug', 'info', 'warn', 'error']

export const tabs = [
  {
    value: 's3-api',
    label: 'S3 API',
    fields: [
      s3('region', 'Region'),
      s3('max_buckets_per_user', 'Max buckets per user'),
      s3('encrypt_new_buckets', 'Encrypt new buckets'),
      server('port', 'S3 port'),
      server('max_connections', 'Max connections'),
      server('max_requests', 'Max requests'),
      server('read_stall_timeout', 'Read stall timeout'),
      server('write_stall_timeout', 'Write stall timeout'),
      tls('enabled', 'TLS enabled'),
      tls('cert_file', 'TLS certificate file'),
      tls('key_file', 'TLS key file'),
    ],
  },
  {
    value: 'filecoin',
    label: 'Filecoin',
    fields: [
      filecoin('network', 'Network', ['calibration', 'mainnet']),
      filecoin('rpc_url', 'RPC URL'),
      filecoin('anchor_provider_tier', 'Provider requirement', ['approved', 'endorsed', 'none']),
      filecoin('default_copies', 'Default replicas'),
      filecoin('with_cdn', 'Use CDN'),
      filecoin('allow_private_networks', 'Allow private networks'),
      speed('auto_scope', 'Automatic speed tests', ['trusted', 'all']),
      speed('retest_interval', 'Speed retest interval'),
      observability('interval', 'Observability interval'),
      observability('timeout', 'Observability timeout'),
      observability('concurrency', 'Observability concurrency'),
    ],
  },
  {
    value: 'cache',
    label: 'Cache',
    fields: [
      cache('dir', 'Directory'),
      cache('max_size_gb', 'Max cache size (GiB)'),
      cache('eviction_policy', 'Eviction policy', {
        lru: 'LRU (capacity based)',
        after_upload: 'After remote upload',
        none: 'No automatic eviction',
      }),
      cache('lru_high_watermark_percent', 'LRU high watermark (%)'),
      cache('lru_low_watermark_percent', 'LRU low watermark (%)'),
    ],
  },
  {
    value: 'workers',
    label: 'Workers',
    fields: [
      tasks('concurrency', 'Task concurrency'),
      tasks('poll_interval', 'Task poll interval'),
      tasks('lease_duration', 'Task lease duration'),
      tasks('upload_concurrency', 'Upload concurrency'),
      tasks('commit_max_pieces', 'Batch size'),
      tasks('commit_max_wait', 'Batch wait'),
      tasks('removal_max_pieces', 'Removal batch size'),
      tasks('removal_max_wait', 'Removal batch wait'),
      tasks('commit_max_backlog', 'Batch backlog'),
      tasks('commit_seal_on_cache_pressure', 'Submit batches early to free cache space'),
    ],
  },
  {
    value: 'logging',
    label: 'Logging',
    fields: [
      logging('level', 'Level', levels),
      logging('format', 'Format', ['json', 'text']),
      access('enabled', 'S3 access log'),
      access('level', 'S3 access log level', levels),
    ],
  },
  { value: 'runtime', label: 'Runtime', fields: [] },
] satisfies { value: string; label: string; fields: Setting[] }[]

export const runtimeFields = [
  'database.driver',
  'database.dsn',
  'database.max_open_conns',
  'database.max_idle_conns',
  'admin.addr',
]

export function changeSetting(
  draft: SettingsEditableConfig,
  setting: Setting,
  next: Value,
  data: Pick<SettingsData, 'writable' | 'env_managed' | 'defaults'>
) {
  if (!data.writable || data.env_managed[setting.field]) return
  if (setting.field === 'filecoin.network' && typeof next === 'string' && !data.env_managed['filecoin.rpc_url']) {
    const defaults = data.defaults.filecoin_rpc_urls
    const previous = defaults[draft.filecoin.network.trim().toLowerCase()]
    const current = draft.filecoin.rpc_url.trim()
    const replacement = defaults[next.trim().toLowerCase()]
    if (replacement && (!current || current === previous)) draft.filecoin.rpc_url = replacement
  }
  setting.change(draft, next)
}

const editable = tabs.flatMap((tab) => tab.fields)

export function editSettings(
  edits: SettingEdit[],
  form: SettingsEditableConfig,
  setting: Setting,
  value: Value,
  data: Pick<SettingsData, 'writable' | 'env_managed' | 'defaults' | 'config'>
) {
  const next = structuredClone(form)
  changeSetting(next, setting, value, data)
  const newNetworkEdit = setting.field === 'filecoin.network' && !edits.some((edit) => edit.setting === setting)
  for (const field of editable) {
    const before = field.read(form)
    const after = field.read(next)
    if (before === after) continue
    const initial =
      newNetworkEdit && field.field === 'filecoin.rpc_url'
        ? data.config.filecoin.rpc_url
        : (edits.find((edit) => edit.setting === field)?.initial ?? before)
    edits = [...edits.filter((edit) => edit.setting !== field), { setting: field, initial, value: after }]
  }
  return edits
}

export function editsAfterSave(edits: SettingEdit[], submitted: SettingEdit[], saved: SettingsEditableConfig) {
  return edits.flatMap((edit) => {
    const previous = submitted.find((item) => item.setting === edit.setting)
    if (!previous) return [edit]
    if (previous.value === edit.value) return []
    return [{ ...edit, initial: edit.setting.read(saved) }]
  })
}
