<script lang="ts">
  import Banner from '$lib/components/app/Banner.svelte'

  let { id, message }: { id: string; message: string } = $props()
</script>

<Banner tone="warning" class="max-w-sm whitespace-normal">
  <span {id}>{message}</span>
</Banner>
