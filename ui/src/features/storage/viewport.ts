import type { Rect, Viewport } from '@xyflow/svelte'

const padding = 24

export function laneViewport(lanes: Rect, width: number): Viewport {
  const available = width - 2 * padding
  const zoom = Math.max(0.8, Math.min(1.25, available / lanes.width)) / 1.2
  return {
    zoom,
    x: Math.max(padding, (width - lanes.width * zoom) / 2) - lanes.x * zoom,
    y: padding - lanes.y * zoom,
  }
}

function revealAxis(offset: number, position: number, size: number, zoom: number, screen: number) {
  const start = position * zoom + offset
  const length = size * zoom
  if (length > screen - padding * 2 || start < padding) return padding - position * zoom
  return offset + Math.min(0, screen - padding - start - length)
}

export function revealNode(viewport: Viewport, target: Rect, width: number, height: number): Viewport {
  const { x, y, zoom } = viewport
  return {
    x: revealAxis(x, target.x, target.width, zoom, width),
    y: revealAxis(y, target.y, target.height, zoom, height),
    zoom,
  }
}
