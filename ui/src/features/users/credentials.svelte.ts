import { createContext } from 'svelte'
import type { S3User, S3UserCredentials } from '@/api/client'
import { mutations } from '@/queries'

class UserCredentials {
  readonly create = mutations.createS3User()
  readonly rotate = mutations.rotateS3UserSecret()
  creating = $state(false)
  rotation = $state.raw<{ user: S3User; pending: boolean; error?: string } | null>(null)
  result = $state.raw<S3UserCredentials | null>(null)
}

const [getUserCredentials, setUserCredentials] = createContext<UserCredentials>()

export { getUserCredentials }

export function provideUserCredentials() {
  setUserCredentials(new UserCredentials())
}
