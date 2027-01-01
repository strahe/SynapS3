<script lang="ts">
  import * as Dialog from '$lib/components/ui/dialog/index.js'
  import CopyButton from './CopyButton.svelte'

  let { title, text, onClose }: { title: string; text: string | null; onClose: () => void } = $props()
</script>

<Dialog.Root
  open={text !== null}
  onOpenChange={(open) => {
    if (!open) onClose()
  }}
>
  <Dialog.Content class="max-h-[90dvh] overflow-y-auto sm:max-w-2xl">
    <Dialog.Header>
      <Dialog.Title>{title}</Dialog.Title>
      <Dialog.Description class="sr-only">Detailed text for {title}</Dialog.Description>
    </Dialog.Header>
    <pre
      class="max-h-80 min-w-0 overflow-auto rounded-md border bg-muted/50 p-3 font-mono text-xs break-all whitespace-pre-wrap"
    >{text}</pre>
    <Dialog.Footer>
      {#if text !== null}
        <CopyButton value={text} />
      {/if}
    </Dialog.Footer>
  </Dialog.Content>
</Dialog.Root>
