import { RequestError } from '@/api/client'

export function errorMessage(error: unknown, fallback = 'Please try again.') {
  return error instanceof RequestError ? error.message : fallback
}
