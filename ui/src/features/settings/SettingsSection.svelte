<script lang="ts">
  import type { Snippet } from 'svelte'
  import * as Card from '$lib/components/ui/card/index.js'

  let { title, action, children }: { title?: string; action?: Snippet; children: Snippet } = $props()
</script>

<Card.Root>
  {#if title || action}
    <Card.Header>
      {#if title}
        <Card.Title>{title}</Card.Title>
      {/if}
      {#if action}
        <Card.Action>{@render action()}</Card.Action>
      {/if}
    </Card.Header>
  {/if}
  <Card.Content>{@render children()}</Card.Content>
</Card.Root>
