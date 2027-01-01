import { useMutationState } from '@tanstack/svelte-query'

export function usePendingTaskAction() {
  const retries = useMutationState({
    filters: { mutationKey: ['retryTask'], status: 'pending' },
    select: (mutation) => mutation.state.variables,
  })
  const acknowledgements = useMutationState({
    filters: { mutationKey: ['acknowledgeTask'], status: 'pending' },
    select: (mutation) => mutation.state.variables,
  })

  return (id: number | null | undefined) => {
    if (id == null) return
    if (retries.includes(id)) return 'retry'
    if (acknowledgements.includes(id)) return 'acknowledge'
  }
}
