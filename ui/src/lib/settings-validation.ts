import type { SettingsEditableConfig, SettingsFieldError, SettingsUpdatePayload } from '@/api/client'

export type SettingsValidationDraft = {
  payloadKey: string
  validation_errors: SettingsFieldError[]
}

export function settingsValidationKey(
  writable: boolean | undefined,
  form: SettingsEditableConfig | undefined,
  payload: SettingsUpdatePayload | null
) {
  if (!writable || !form || !payload || !Object.keys(payload).length) return null
  return JSON.stringify([form, payload])
}

export function activeSettingsValidationErrors(
  baseErrors: SettingsFieldError[],
  draft: SettingsValidationDraft | null | undefined,
  currentPayloadKey: string | null | undefined
) {
  if (draft && currentPayloadKey && draft.payloadKey === currentPayloadKey) {
    return draft.validation_errors
  }
  return baseErrors
}
