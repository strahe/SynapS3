<script lang="ts">
  import { createQuery } from '@tanstack/svelte-query'
  import type { Snippet } from 'svelte'
  import { APIError, type TaskSubjectInfo } from '@/api/client'
  import { taskSubjectFields } from '@/lib/tasks'
  import { queries } from '@/queries'
  import CopyableValue from '$lib/components/app/CopyableValue.svelte'

  let {
    type,
    subjectKey,
    surface,
  }: {
    type: TaskSubjectInfo['subject_type']
    subjectKey: string
    surface: Snippet<[Snippet]>
  } = $props()

  const query = createQuery(() => queries.taskSubject(type, subjectKey))
</script>

{#snippet content()}
  {#if query.data}
    <div class="flex min-w-0 flex-col gap-2">
      {#if type === 'storage_commit_request'}
        <CopyableValue label="Batch ID" value={subjectKey} monospace maxLength={24} />
      {/if}
      <dl class="flex min-w-0 flex-col gap-2">
        {#each taskSubjectFields(query.data) as field (field.label)}
          <div>
            <dt class="text-xs opacity-75">{field.label}</dt>
            <dd class="text-sm whitespace-pre-wrap break-all">
              {field.value}{#if field.note}
                <span class="block text-xs opacity-75">{field.note}</span>
              {/if}
            </dd>
          </div>
        {/each}
      </dl>
      {#if query.error}
        <p role="status">Could not update information. Close and reopen to try again.</p>
      {/if}
    </div>
  {:else if query.error instanceof APIError && query.error.status === 404}
    <p role="status">Subject information is no longer available.</p>
  {:else if query.error}
    <p role="status">Could not load information. Close and reopen to try again.</p>
  {:else}
    <p role="status">Loading…</p>
  {/if}
{/snippet}

{@render surface(content)}
