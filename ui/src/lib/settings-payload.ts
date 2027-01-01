import type { SettingsEditableConfig, SettingsUpdatePayload } from '../api/client'

export function buildSettingsPayload(
  form: SettingsEditableConfig,
  current: SettingsEditableConfig,
  envManaged: Record<string, string>
): SettingsUpdatePayload {
  function changes<T extends object>(next: T, base: T, prefix: string) {
    const payload: Record<string, unknown> = {}
    for (const key in next) {
      const field = prefix + key
      const value = next[key]
      const previous = base[key]
      if (value === previous || Object.hasOwn(envManaged, field)) continue
      if (value && previous && typeof value === 'object' && typeof previous === 'object') {
        const nested = changes(value, previous, field + '.')
        if (Object.keys(nested).length) payload[key] = nested
      } else {
        payload[key] = value
      }
    }
    return payload
  }

  return changes(form, current, '')
}
