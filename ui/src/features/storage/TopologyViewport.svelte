<script lang="ts">
  import { useSvelteFlow, useSvelteFlowStore } from '@xyflow/svelte'
  import { untrack } from 'svelte'
  import { laneViewport, revealNode } from './viewport'

  let { resetKey, focusID, laneIDs }: { resetKey: string; focusID: string | null; laneIDs: string[] } = $props()
  const store = useSvelteFlowStore()
  const { getNodesBounds, getViewport, setViewport, getInternalNode } = useSvelteFlow()
  let initialized: string | undefined
  let focused: string | null = null

  $effect(() => {
    if (!focusID) focused = null
    const { width, height, nodesInitialized, viewportInitialized } = store
    if (!nodesInitialized || !viewportInitialized || width <= 0 || height <= 0) return
    const reset = initialized !== resetKey
    if (!reset && focused === focusID) return
    const lanes = getNodesBounds(laneIDs)
    if (!lanes.width) return
    const previous = untrack(getViewport)
    let next = reset ? laneViewport(lanes, width) : previous
    if (focusID) {
      if (!getInternalNode(focusID)) return
      next = revealNode(next, getNodesBounds([focusID]), width, height)
    }
    initialized = resetKey
    focused = focusID
    if (previous.x !== next.x || previous.y !== next.y || previous.zoom !== next.zoom) {
      untrack(() => void setViewport(next))
    }
  })
</script>
