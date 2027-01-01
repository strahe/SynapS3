<script lang="ts">
  import { HardDriveIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { createMutation } from '@tanstack/svelte-query'
  import { type AuthSession, api } from '@/api/client'
  import { errorMessage } from '@/lib/errors'
  import * as Alert from '$lib/components/ui/alert/index.js'
  import { Button } from '$lib/components/ui/button/index.js'
  import { Checkbox } from '$lib/components/ui/checkbox/index.js'
  import * as Field from '$lib/components/ui/field/index.js'
  import { Input } from '$lib/components/ui/input/index.js'
  import { Spinner } from '$lib/components/ui/spinner/index.js'

  let { onAuthenticated }: { onAuthenticated: (session: AuthSession) => void } = $props()
  let username = $state('admin')
  let password = $state('')
  let remember = $state(false)
  const login = createMutation(() => ({ mutationFn: api.login, onSuccess: onAuthenticated }))
  const canSubmit = $derived(username.trim() && password && !login.isPending)
  function submit(e: SubmitEvent) {
    e.preventDefault()
    if (canSubmit) login.mutate({ username, password, remember })
  }
</script>

<form class="flex w-full max-w-sm flex-col gap-5" onsubmit={submit}>
  <div class="flex items-center gap-3">
    <div class="flex size-10 items-center justify-center rounded-md bg-primary text-primary-foreground">
      <HugeiconsIcon icon={HardDriveIcon} strokeWidth={1.75} aria-hidden="true" />
    </div>
    <div>
      <h1 class="text-lg leading-tight font-semibold">SynapS3 Admin</h1>
      <p class="text-sm text-muted-foreground">Sign in to continue.</p>
    </div>
  </div>
  {#if login.isError}
    <Alert.Root variant="destructive" role="alert">
      <Alert.Description>{errorMessage(login.error, 'Could not sign in. Try again.')}</Alert.Description>
    </Alert.Root>
  {/if}
  <Field.FieldGroup>
    <Field.Field>
      <Field.FieldLabel for="admin-username">Username</Field.FieldLabel>
      <Input id="admin-username" autocomplete="username" bind:value={username} />
    </Field.Field>
    <Field.Field data-invalid={login.isError}>
      <Field.FieldLabel for="admin-password">Password</Field.FieldLabel>
      <Input
        id="admin-password"
        type="password"
        autocomplete="current-password"
        bind:value={password}
        aria-invalid={login.isError}
      />
    </Field.Field>
    <Field.Field orientation="horizontal">
      <Checkbox id="admin-remember" bind:checked={remember} />
      <Field.FieldContent>
        <Field.FieldLabel for="admin-remember">Keep me signed in</Field.FieldLabel>
        <Field.FieldDescription>Use only on a trusted device.</Field.FieldDescription>
      </Field.FieldContent>
    </Field.Field>
  </Field.FieldGroup>
  <Button type="submit" size="lg" disabled={!canSubmit}>
    {#if login.isPending}
      <Spinner data-icon="inline-start" />
    {/if}
    Sign in
  </Button>
</form>
