<script lang="ts">
  import type { Snippet } from 'svelte'
  import * as Breadcrumb from '$lib/components/ui/breadcrumb/index.js'

  let { children, class: className }: { children: Snippet; class?: string } = $props()
</script>

<!-- biome-ignore lint/a11y/useValidAriaRole lint/a11y/useValidAriaValues: Clear the default disabled link attributes on the current page. -->
<Breadcrumb.Page role={undefined} aria-disabled={undefined} class={className}> {@render children()} </Breadcrumb.Page>
