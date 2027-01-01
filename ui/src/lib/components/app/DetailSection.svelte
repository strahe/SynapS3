<script lang="ts">
  import type { Snippet } from 'svelte'

  let { title, action, children }: { title: string; action?: Snippet; children: Snippet } = $props()
</script>

<section class="flex min-w-0 flex-col gap-3">
  <div class="flex min-w-0 items-center justify-between gap-2">
    <h3 class="text-sm font-semibold">{title}</h3>
    {@render action?.()}
  </div>
  {@render children()}
</section>
