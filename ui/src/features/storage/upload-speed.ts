import { useMutationState } from '@tanstack/svelte-query'
import { onDestroy } from 'svelte'
import { toast } from 'svelte-sonner'
import { getAdminAuthEpoch } from '@/api/client'
import { providerUploadSpeedTestErrorMessage } from '@/lib/provider-upload-speed'
import { mutations } from '@/queries'

export function createProviderSpeedTest() {
  const request = mutations.testProviderUploadSpeed()
  const pending = useMutationState({
    filters: { mutationKey: ['testProviderUploadSpeed'], status: 'pending' },
    select: (mutation) => mutation.state.variables,
  })
  let mounted = true
  onDestroy(() => {
    mounted = false
  })

  function isTesting(id: string) {
    return pending.includes(id)
  }

  async function start(id: string, name: string, showInline?: () => boolean) {
    if (isTesting(id)) return
    const epoch = getAdminAuthEpoch()
    try {
      await request.mutateAsync(id)
    } catch (error) {
      if (epoch !== getAdminAuthEpoch()) return
      const description = providerUploadSpeedTestErrorMessage(error, name)
      if (mounted && showInline?.()) return description
      toast.error('Upload speed test not started', { description })
    }
  }

  return { isTesting, start, request }
}
