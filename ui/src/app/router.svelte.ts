import { createBrowserHistory, type HistoryLocation } from '@tanstack/history'
import { defaultParseSearch, defaultStringifySearch } from '@tanstack/router-core'

type Search = Record<string, unknown>
type Navigation = { replace?: boolean; state?: Record<string, unknown> }

function readLocation(location: HistoryLocation) {
  const pathname = location.pathname.replace(/\/+$/, '') || '/'
  const match = /^\/buckets\/([^/]+)$/.exec(pathname)
  let bucket = ''
  if (match?.[1]) {
    try {
      bucket = decodeURIComponent(match[1])
    } catch {
      bucket = ''
    }
  }
  const search: Search = defaultParseSearch(location.search)
  const state: HistoryLocation['state'] & Record<string, unknown> = { ...location.state }
  return { pathname, search, state, bucket }
}

const history = createBrowserHistory()
let current = $state.raw(readLocation(history.location))
const listPositions: Array<{ key: string; top: number } | undefined> = []

export function restoreListScroll(ready: () => boolean) {
  $effect(() => {
    const { __TSR_index: index, __TSR_key: key } = current.state
    if (!key || !ready()) return
    const saved = listPositions[index]
    listPositions[index] = undefined
    if (saved?.key === key) window.scrollTo({ top: saved.top })
    return history.subscribe(({ action }) => {
      if (action.type !== 'REPLACE') listPositions[index] = { key, top: window.scrollY }
    })
  })
}

export const route = {
  get pathname() {
    return current.pathname
  },
  get search() {
    return current.search
  },
  get state() {
    return current.state
  },
  get bucket() {
    return current.bucket
  },
}

export function href(path: string, search: Search = {}) {
  return path + defaultStringifySearch(search)
}

function visit(path: string, options: Navigation) {
  const state = $state.snapshot(options.state ?? {})
  if (options.replace) history.replace(path, state)
  else history.push(path, state)
}

export function navigate(path: string, search?: Search, options: Navigation = {}) {
  visit(href(path, search), options)
}

function followLink(event: MouseEvent) {
  if (event.defaultPrevented || event.button !== 0 || event.ctrlKey || event.metaKey || event.altKey || event.shiftKey)
    return
  if (!(event.target instanceof Element)) return
  const link = event.target.closest('a[href]')
  if (!(link instanceof HTMLAnchorElement) || link.target || link.hasAttribute('download')) return
  if (link.origin !== window.location.origin || link.hash || link.pathname.startsWith('/api/')) return
  event.preventDefault()
  if (link.href === window.location.href) return
  visit(link.pathname + link.search, {})
}

export function listenForNavigation() {
  const unsubscribe = history.subscribe(({ location }) => {
    current = readLocation(location)
  })
  document.addEventListener('click', followLink)
  return () => {
    document.removeEventListener('click', followLink)
    unsubscribe()
    listPositions.length = 0
  }
}

if (import.meta.hot) import.meta.hot.dispose(() => history.destroy())
