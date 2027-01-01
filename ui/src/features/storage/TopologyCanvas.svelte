<script lang="ts">
  import '@xyflow/svelte/dist/style.css'
  import { DatabaseIcon } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import {
    Background,
    Controls,
    type Edge,
    MarkerType,
    type Node,
    type OnSelectionChange,
    PanOnScrollMode,
    Position,
    SvelteFlow,
  } from '@xyflow/svelte'
  import { untrack } from 'svelte'
  import {
    storageTopologyGraphLayout as layout,
    type StorageTopologyEdge,
    type StorageTopologyGraph,
    type StorageTopologyNode,
    type StorageTopologySelection,
  } from '@/lib/storage-topology'
  import EmptyState from '$lib/components/app/EmptyState.svelte'
  import TopologyNode from './TopologyNode.svelte'
  import TopologyViewport from './TopologyViewport.svelte'

  type VisualNode = Node<{ item: StorageTopologyNode } | { label: string }, 'item' | 'lane'>
  type VisualEdge = Edge<{ item: StorageTopologyEdge }, 'smoothstep'>

  let {
    graph,
    selection,
    focusID,
    resetKey,
    onSelect,
  }: {
    graph: StorageTopologyGraph
    selection: StorageTopologySelection | null
    focusID: string | null
    resetKey: string
    onSelect: (selection: StorageTopologySelection | null) => void
  } = $props()

  const nodeTypes = { item: TopologyNode, lane: TopologyNode }
  const card = { width: 256, height: 96 }
  const lanes: VisualNode[] = [
    { id: 'lane:buckets', label: 'Buckets', x: layout.bucketX },
    { id: 'lane:data-sets', label: 'Data sets', x: layout.dataSetX },
    { id: 'lane:providers', label: 'Providers', x: layout.providerX },
  ].map(({ id, label, x }) => ({
    id,
    type: 'lane',
    data: { label },
    position: { x, y: -70 },
    measured: { width: card.width, height: 29 },
    focusable: false,
    selectable: false,
    handles: [],
  }))
  const laneIDs = lanes.map((lane) => lane.id)
  const source = { type: 'source', position: Position.Right, x: card.width, y: card.height / 2 } as const
  const target = { type: 'target', position: Position.Left, x: 0, y: card.height / 2 } as const
  const nodes = $derived(
    lanes.concat(
      graph.nodes.map(
        (item): VisualNode => ({
          id: item.id,
          type: 'item',
          data: { item },
          position: { x: item.x, y: item.y },
          measured: card,
          handles: item.kind === 'bucket' ? [source] : item.kind === 'provider' ? [target] : [source, target],
          selected: selection?.type === 'node' && selection.id === item.id,
          ariaLabel: item.data.path,
        })
      )
    )
  )
  const edges = $derived(
    graph.edges.map((item): VisualEdge => {
      const stroke = item.tone === 'neutral' ? 'var(--muted-foreground)' : `var(--status-${item.tone})`
      const selected = selection?.type === 'edge' && selection.id === item.id
      return {
        id: item.id,
        type: 'smoothstep',
        source: item.source,
        target: item.target,
        data: { item },
        selected,
        focusable: true,
        ariaLabel: item.data.path,
        interactionWidth: 24,
        style: `stroke:${stroke};stroke-width:${selected ? 3 : 2}`,
        markerEnd: { type: MarkerType.ArrowClosed, color: stroke },
      }
    })
  )

  const change: OnSelectionChange<VisualNode, VisualEdge> = ({ nodes, edges }) => {
    const node = nodes[0]?.data
    const edge = edges[0]?.data?.item
    untrack(() => {
      if (node && 'item' in node && (selection?.type !== 'node' || selection.id !== node.item.id)) {
        onSelect({ type: 'node', id: node.item.id, kind: node.item.kind })
      } else if (edge && (selection?.type !== 'edge' || selection.id !== edge.id)) {
        onSelect({ type: 'edge', id: edge.id, kind: edge.kind })
      }
    })
  }
</script>

{#if graph.nodes.length}
  <SvelteFlow
    {nodes}
    {edges}
    {nodeTypes}
    minZoom={0.12}
    maxZoom={1.8}
    nodesDraggable={false}
    nodesConnectable={false}
    clickConnect={false}
    deleteKey={[]}
    multiSelectionKey={[]}
    selectionKey={[]}
    onlyRenderVisibleElements
    panOnDrag
    panOnScroll
    panOnScrollMode={PanOnScrollMode.Vertical}
    zoomOnScroll={false}
    zoomOnPinch
    zoomOnDoubleClick={false}
    onpaneclick={() => onSelect(null)}
    onselectionchange={change}
    aria-label="Storage topology"
    style="--xy-background-color: var(--card); --xy-controls-button-background-color: var(--background);"
  >
    <TopologyViewport {laneIDs} {resetKey} {focusID} />
    <Background patternColor="var(--border)" gap={20} />
    <Controls
      showLock={false}
      buttonColor="var(--foreground)"
      buttonBorderColor="var(--border)"
      buttonBgColorHover="var(--muted)"
      buttonColorHover="var(--foreground)"
    />
  </SvelteFlow>
{:else}
  <div class="flex h-full min-h-0 items-center justify-center p-6">
    <EmptyState title="No topology" description="No observations match the current filters.">
      {#snippet icon()}
        <HugeiconsIcon icon={DatabaseIcon} aria-hidden="true" />
      {/snippet}
    </EmptyState>
  </div>
{/if}
