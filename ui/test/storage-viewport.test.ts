import { expect, test } from 'vitest'
import { laneViewport, revealNode } from '../src/features/storage/viewport'

test('a deep link to an offscreen replica pans without changing zoom or the visible column', () => {
  const viewport = laneViewport({ x: 0, y: -70, width: 1176, height: 29 }, 1200)
  const target = { x: 460, y: 3100, width: 256, height: 96 }
  const moved = revealNode(viewport, target, 1200, 620)
  expect(moved.x).toBe(viewport.x)
  expect(moved.zoom).toBe(viewport.zoom)
  expect(moved.y + (target.y + target.height) * moved.zoom).toBeCloseTo(596)
  expect(revealNode(moved, target, 1200, 620)).toEqual(moved)
})

test('an oversized target remains readable from the top left in a narrow viewport', () => {
  const target = { x: 460, y: 3100, width: 256, height: 96 }
  const moved = revealNode({ x: -950, y: -6000, zoom: 1.75 }, target, 360, 180)
  expect(moved.zoom).toBe(1.75)
  expect(moved.x + target.x * moved.zoom).toBe(24)
  expect(moved.y + target.y * moved.zoom).toBe(24)
})
