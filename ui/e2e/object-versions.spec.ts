import type { Page, Route } from '@playwright/test'
import type {
  DeletedObjectItem,
  ObjectItem,
  ObjectListResponse,
  ObjectUploadResponse,
  ObjectVersionItem,
  ObjectVersionListResponse,
} from '../src/api/client'
import { createOwnedBucket, expect, test } from './fixtures'

const bucket = 'version-review-e2e'
const endpoint = `**/api/v1/buckets/${bucket}/objects`
const key = 'sample.txt'
const marker = 'delete-marker'
const source = 'previous-data'
const timestamp = '2026-10-01T00:00:00Z'
const deleted: DeletedObjectItem = {
  key,
  delete_marker_version_id: marker,
  restore_version_id: source,
  restore_size: 16,
  restore_content_type: 'text/plain',
  restore_etag: 'etag',
  deleted_at: timestamp,
}

function history(current: string, ids: string[]) {
  const versions = ids.map(
    (id): ObjectVersionItem => ({
      key,
      version_id: id,
      size: id.startsWith(marker) ? 0 : 16,
      state: 'stored',
      status: 'success',
      is_delete_marker: id.startsWith(marker),
      location: { cache: true, filecoin: true },
      content_type: 'text/plain',
      etag: id,
      created_at: timestamp,
      updated_at: timestamp,
      is_current: id === current,
    })
  )
  return { versions, current_version_id: current, has_more: false }
}

async function openReview(page: Page, adminURL: string, action: 'restore' | 'delete', latest = source, pages = 1) {
  await page.clock.install()
  await page.route('**/api/v1/events', (route) => route.fulfill({ status: 204 }))
  const writes: string[] = []
  await page.route(`${endpoint}/**`, (route) => {
    writes.push(route.request().url())
    return route.abort()
  })
  const item = { ...deleted, restore_version_id: latest }
  const newer = latest === source ? [] : [latest]
  const older = latest === source ? ['older'] : ['older', 'oldest']
  const markers = [
    marker,
    ...Array.from({ length: pages === 1 ? 0 : pages === 2 ? 47 : 48 }, (_, i) => `${marker}-${i}`),
  ]
  const previous = pages === 3 ? Array.from({ length: 49 }, (_, i) => `${marker}-prior-${i}`) : []
  const ids = [...markers, ...newer, source, ...previous, ...older]
  await page.route(`${endpoint}/deleted?*`, (route) => route.fulfill({ json: { objects: [item], has_more: false } }))
  await page.route(`${endpoint}/versions?*`, (route) => {
    const cursor = new URL(route.request().url()).searchParams.get('version_marker')
    const start = cursor ? ids.indexOf(cursor) + 1 : 0
    const rows = ids.slice(start, start + 50)
    const more = start + rows.length < ids.length
    return route.fulfill({
      json: {
        ...history(item.delete_marker_version_id, rows),
        has_more: more,
        next_version_marker: more ? rows.at(-1) : undefined,
      },
    })
  })
  await createOwnedBucket(page, adminURL, bucket)
  await page.getByRole('tab', { name: 'Trash' }).click()
  const versions = await openVersions(page)
  if (pages === 3) await versions.getByRole('button', { name: 'Next', exact: true }).click()
  await page.getByRole('button', { name: `Actions for ${source}` }).click()
  const name = action === 'restore' ? 'Restore as new version' : 'Permanently delete'
  await page.getByRole('menuitem', { name }).click()
  const review = page.getByRole(action === 'restore' ? 'dialog' : 'alertdialog', { name })
  await expect(review.getByRole('button', { name })).toBeEnabled()
  return {
    review,
    writes,
    item,
    ids,
    markers: pages === 3 ? [] : markers,
    removed: pages === 3 ? [source] : [...newer, source],
    retained: older,
  }
}

for (const first of ['versions', 'trash']) {
  test(`a replacement invalidates the reviewed restore when ${first} refreshes first`, async ({
    page,
    systemServer,
  }) => {
    const { review, writes } = await openReview(page, systemServer.adminURL, 'restore')
    await expect(review).toContainText(marker)
    const trash = Promise.withResolvers<Route>()
    const versions = Promise.withResolvers<Route>()
    await page.route(`${endpoint}/deleted?*`, (route) => trash.resolve(route))
    await page.route(`${endpoint}/versions?*`, (route) => versions.resolve(route))
    await page.clock.fastForward(15_001)
    const [list, details] = await Promise.all([trash.promise, versions.promise])
    const replace = () => details.fulfill({ json: history('replacement', ['replacement', marker, source, 'older']) })
    const clear = () => list.fulfill({ json: { objects: [], has_more: false } })
    await (first === 'versions' ? replace() : clear())
    await expect(review).toBeHidden()
    await (first === 'versions' ? clear() : replace())
    await expect(page.getByText('Trash is empty', { exact: true })).toBeVisible()
    await expect(review).toBeHidden()
    expect(writes).toEqual([])
  })
}

test('an older version stays available when the Trash restore version is on a previous page', async ({
  page,
  systemServer,
}) => {
  const { review } = await openReview(page, systemServer.adminURL, 'restore', 'newest', 2)
  await review.getByRole('button', { name: 'Cancel' }).click()
  await page.getByRole('button', { name: 'Next', exact: true }).click()
  await page.getByRole('button', { name: 'Actions for older', exact: true }).click()
  await page.getByRole('menuitem', { name: 'Restore as new version' }).click()
  await expect(review.getByRole('button', { name: 'Restore as new version' })).toBeEnabled()
})

test('a new Trash marker restarts pagination before the next version review', async ({ page, systemServer }) => {
  const { review, writes, item, ids, retained } = await openReview(page, systemServer.adminURL, 'restore', 'newest', 3)
  const versions = page.getByRole('dialog', { name: 'Object versions' })
  item.delete_marker_version_id = `${marker}-next`
  ids.unshift(item.delete_marker_version_id)
  await page.clock.fastForward(15_001)
  await expect(review).toBeHidden()
  await expect(versions.getByRole('button', { name: 'Previous', exact: true })).toBeDisabled()
  await expect(versions.getByText('Delete marker', { exact: true })).toHaveCount(50)
  await versions.getByRole('button', { name: 'Next', exact: true }).click()
  await versions.getByRole('button', { name: `Actions for ${source}` }).click()
  await page.getByRole('menuitem', { name: 'Restore as new version' }).click()
  await expect(review.locator(`[aria-label="Current version: ${item.delete_marker_version_id}"]`)).toHaveCount(1)

  const pending = Promise.withResolvers<Route>()
  await page.route(`${endpoint}/versions?*`, (route) => pending.resolve(route))
  item.restore_version_id = 'older'
  await page.clock.fastForward(15_001)
  const request = await pending.promise
  await expect(page.locator('[aria-label="Restore version: older"]')).toHaveCount(1)
  await expect(review).toBeHidden()
  await request.fulfill({ json: history(item.delete_marker_version_id, retained) })
  await expect(versions.getByRole('button', { name: 'Actions for older', exact: true })).toBeVisible()
  expect(writes).toEqual([])
})

for (const action of ['restore', 'delete'] as const) {
  for (const [change, pages] of [
    ['one removal', 1],
    ['two removals', 1],
    ['two removals across pages', 2],
    ['two removals across three pages', 3],
  ] as const) {
    test(`Trash invalidates a missing ${action} source after ${change} before history catches up`, async ({
      page,
      systemServer,
    }) => {
      const initial = change === 'one removal' ? source : 'newest'
      const { review, writes, markers, removed, retained } = await openReview(
        page,
        systemServer.adminURL,
        action,
        initial,
        pages
      )
      const pending = Promise.withResolvers<Route>()
      let latest = initial
      await page.route(`${endpoint}/versions?*`, (route) => pending.resolve(route))
      await page.route(`${endpoint}/deleted?*`, (route) =>
        route.fulfill({ json: { objects: [{ ...deleted, restore_version_id: latest }], has_more: false } })
      )
      if (pages === 3) {
        await page.clock.fastForward(310_001)
        await pending.promise
        await expect(page.locator(`[aria-label="Restore version: ${initial}"]`)).toHaveCount(1)
      }
      if (initial !== source && action === 'restore') {
        latest = source
        await page.clock.fastForward(15_001)
        await expect(page.locator(`[aria-label="Restore version: ${source}"]`)).toHaveCount(1)
        await expect(review.getByRole('button', { name: 'Restore as new version' })).toBeEnabled()
      }
      latest = 'older'
      await page.clock.fastForward(15_001)
      const request = await pending.promise
      await expect(page.locator('[aria-label="Restore version: older"]')).toHaveCount(1)
      await expect(review).toBeHidden()
      for (const id of pages > 1 ? removed : [...removed, ...retained]) {
        await expect(page.locator('[role="menuitem"]')).toHaveCount(0)
        await page.getByRole('button', { name: `Actions for ${id}`, exact: true }).click()
        const restore = page.getByRole('menuitem', { name: 'Restore as new version' })
        const remove = page.getByRole('menuitem', { name: 'Permanently delete' })
        for (const item of [restore, remove]) {
          if (retained.includes(id)) await expect(item).toBeEnabled()
          else await expect(item).toBeDisabled()
        }
        await page.keyboard.press('Escape')
      }
      await request.fulfill({ json: history(marker, [...markers, ...retained]) })
      await expect(page.getByRole('button', { name: `Actions for ${source}` })).toHaveCount(0)
      await expect(page.getByRole('button', { name: 'Actions for older', exact: true })).toBeVisible()
      expect(writes).toEqual([])
    })
  }

  test(`a missing source invalidates the reviewed version ${action}`, async ({ page, systemServer }) => {
    const { review, writes } = await openReview(page, systemServer.adminURL, action)
    await page.route(`${endpoint}/versions?*`, (route) => route.fulfill({ json: history(marker, [marker, 'older']) }))
    await page.clock.fastForward(15_001)
    await expect(review).toBeHidden()
    await expect(page.getByRole('button', { name: 'Actions for older' })).toBeVisible()
    expect(writes).toEqual([])
  })

  for (const pollFirst of [false, true]) {
    test(`a missing version ends ${action} with one explanation ${pollFirst ? 'after' : 'before'} polling`, async ({
      page,
      systemServer,
    }) => {
      const { review } = await openReview(page, systemServer.adminURL, action)
      const pending = Promise.withResolvers<Route>()
      const name = action === 'restore' ? 'Restore as new version' : 'Permanently delete'
      const path = action === 'restore' ? '/versions/restore' : '/permanent-delete'
      let writes = 0
      await page.route(endpoint + path, (route) => {
        writes++
        pending.resolve(route)
      })
      await review.getByRole('button', { name }).dblclick()
      const request = await pending.promise
      await page.route(`${endpoint}/versions?*`, (route) => route.fulfill({ json: history(marker, [marker, 'older']) }))
      if (pollFirst) {
        await page.clock.fastForward(15_001)
        await expect(review).toBeHidden()
      }
      await request.fulfill({ status: 404, json: { error: 'object version not found' } })
      await expect(review).toBeHidden()
      await expect(page.getByRole('button', { name: `Actions for ${source}` })).toHaveCount(0)
      await expect(page.getByRole('button', { name: 'Actions for older' })).toBeVisible()
      const feedback = page
        .locator('[role=alert], [data-sonner-toast][data-type=error]')
        .filter({ hasText: 'The selected version is no longer available.' })
      await expect(feedback).toHaveCount(1)
      await expect(feedback).toContainText(key)
      await expect(feedback).toContainText(source)
      expect(writes).toBe(1)
    })
  }
}

test('an outside click during restore cannot dismiss a subsequent error or prevent a retry', async ({
  page,
  systemServer,
}) => {
  const { review } = await openReview(page, systemServer.adminURL, 'restore')
  const first = Promise.withResolvers<Route>()
  let attempts = 0
  await page.route(`${endpoint}/versions/restore`, (route) => {
    if (++attempts === 1) return first.resolve(route)
    return route.fulfill({ status: 409, json: { code: 'object_version_already_current' } })
  })
  const submit = review.getByRole('button', { name: 'Restore as new version' })
  await submit.click()
  const pending = await first.promise
  await expect(submit).toBeDisabled()
  await page.mouse.click(5, 5)
  await pending.fulfill({ status: 503, json: {} })
  await expect(review.getByRole('alert')).toBeVisible()
  await submit.click()
  await expect(review.getByRole('alert')).toContainText('This version already matches the current object')
  expect(attempts).toBe(2)
})

test('a busy version stays open for retry without an extra error toast', async ({ page, systemServer }) => {
  const { review } = await openReview(page, systemServer.adminURL, 'delete')
  const reason =
    'Storage work for this version is still in progress or awaiting Filecoin confirmation. Check the related task, then try again.'
  await page.route(`${endpoint}/permanent-delete`, (route) => route.fulfill({ status: 409, json: { error: reason } }))
  const submit = review.getByRole('button', { name: 'Permanently delete' })
  await submit.click()
  await expect(review.getByRole('alert')).toContainText(reason)
  await expect(submit).toBeEnabled()
  await expect(page.locator('[data-sonner-toast][data-type=error]')).toHaveCount(0)
})

test('browser history cannot carry a permanent version delete out of Trash', async ({ page, systemServer }) => {
  const { review, writes } = await openReview(page, systemServer.adminURL, 'delete')
  await page.goBack()
  await expect(review).toBeHidden()
  await expect(page.getByRole('tab', { name: 'Objects' })).toHaveAttribute('aria-selected', 'true')
  await page.goForward()
  await expect(page.getByRole('button', { name: `Actions for ${key}` })).toBeVisible()
  await expect(review).toBeHidden()
  expect(writes).toEqual([])
})

async function prepareUploads(page: Page, adminURL: string) {
  await page.route('**/api/v1/events', (route) => route.fulfill({ status: 204 }))
  await createOwnedBucket(page, adminURL, bucket)
  const bucketURL = new URL(`/api/v1/buckets/${bucket}`, adminURL).href
  await expect
    .poll(async () => {
      const response = await page.request.get(bucketURL)
      return (await response.json()).status
    })
    .toBe('ready')
  await page.getByRole('button', { name: 'Refresh' }).click()
  const upload = page.getByRole('dialog', { name: 'Upload files' })
  async function startUpload(names: string[], body: string) {
    await page.getByRole('button', { name: 'Upload files', exact: true }).first().click()
    await upload
      .getByLabel('Files')
      .setInputFiles(names.map((name) => ({ name, mimeType: 'text/plain', buffer: Buffer.from(body) })))
    await upload.getByRole('button', { name: 'Upload', exact: true }).click()
  }
  async function moveToTrash(names: string[]) {
    for (const name of names) {
      const actions = page.getByRole('button', { name: `Actions for ${name}` })
      await actions.click()
      await page.getByRole('menuitem', { name: 'Delete', exact: true }).click()
      await page.getByRole('button', { name: 'Delete object' }).click()
      await expect(actions).toHaveCount(0)
    }
    await expect(page.getByText('No objects yet', { exact: true })).toBeVisible()
  }
  const done = upload.getByRole('button', { name: 'Done' })
  async function uploadVersion(body: string) {
    const response = page.waitForResponse(`${endpoint}/upload?*`)
    await startUpload([key], body)
    await done.click()
    const saved: ObjectUploadResponse = await (await response).json()
    return saved.version_id
  }
  async function readHistory(): Promise<ObjectVersionListResponse> {
    const response = await page.request.get(bucketURL + '/objects/versions?limit=100&key=' + key)
    expect(response.ok()).toBe(true)
    return response.json()
  }
  return { bucketURL, startUpload, uploadVersion, moveToTrash, done, readHistory }
}

async function prepareDataVersions(page: Page, adminURL: string) {
  const setup = await prepareUploads(page, adminURL)
  const { uploadVersion: upload, readHistory } = setup
  const older = await upload('first')
  const newer = await upload('second contents')
  await expect
    .poll(async () => (await readHistory()).versions.filter((v) => v.state === 'stored').length, { timeout: 30_000 })
    .toBe(2)
  return { ...setup, newer, older }
}

async function prepareTrashHistory(page: Page, adminURL: string, paged = false) {
  const { newer, older, uploadVersion: upload, moveToTrash, readHistory } = await prepareDataVersions(page, adminURL)
  if (paged) {
    await page.route(`${endpoint}?*`, async (route) => {
      if (route.request().method() === 'DELETE') {
        for (let i = 1; i < 50; i++) expect((await route.fetch()).ok()).toBe(true)
      }
      await route.continue()
    })
  }
  await moveToTrash([key])
  await page.getByRole('tab', { name: 'Trash' }).click()
  const current = (await readHistory()).current_version_id
  if (!current) throw new Error('Missing delete marker')
  return { newer, older, current, readHistory, upload }
}

async function openVersions(page: Page, paged = false) {
  await page.getByRole('button', { name: `Actions for ${key}` }).click()
  const open = page.getByRole('menuitem', { name: 'Versions', exact: true })
  await open.click()
  await expect(open).toHaveCount(0)
  const versions = page.getByRole('dialog', { name: 'Object versions' })
  if (paged) {
    await expect(versions.getByText('Delete marker', { exact: true })).toHaveCount(50)
    await versions.getByRole('button', { name: 'Next', exact: true }).click()
  }
  return versions
}

for (const view of ['Objects', 'Trash']) {
  test(`a restore conflict retires a reopened ${view} delete review before the list refreshes`, async ({
    page,
    systemServer,
  }) => {
    const { newer, older, moveToTrash, uploadVersion, readHistory } = await prepareDataVersions(
      page,
      systemServer.adminURL
    )
    const trash = view === 'Trash'
    if (trash) await moveToTrash([key])
    const expected = trash ? (await readHistory()).current_version_id : newer
    const reader = await page.context().newPage()
    const release = Promise.withResolvers<void>()
    try {
      await reader.route('**/api/v1/events', (route) => route.fulfill({ status: 204 }))
      await reader.goto(new URL('/buckets', systemServer.adminURL).href)
      await reader.getByRole('link', { name: bucket, exact: true }).click()
      if (trash) await reader.getByRole('tab', { name: 'Trash' }).click()
      const first = Promise.withResolvers<Route>()
      await reader.route(endpoint + '/versions/restore', (route) => first.resolve(route))
      const versions = await openVersions(reader)
      await versions.getByRole('button', { name: `Actions for ${older}` }).click()
      await reader.getByRole('menuitem', { name: 'Restore as new version' }).click()
      await reader.getByRole('button', { name: 'Restore as new version' }).click()
      const pending = await first.promise
      expect(pending.request().postDataJSON()).toEqual({
        key,
        version_id: older,
        expected_current_version_id: expected,
      })
      await reader.goBack()
      await expect(versions).toBeHidden()
      await reader.goForward()
      const actions = reader.getByRole('button', { name: `Actions for ${key}` })
      await actions.click()
      await reader.getByRole('menuitem', { name: trash ? 'Permanently delete' : 'Delete', exact: true }).click()
      const review = reader.getByRole('alertdialog', { name: trash ? 'Permanently delete object' : 'Delete object' })
      await expect(review.getByText('15 B', { exact: true })).toBeVisible()
      await reader.route(endpoint + (trash ? '/deleted?*' : '?*'), async (route) => {
        await release.promise
        await route.continue()
      })
      const replacement = await uploadVersion('the new unreviewed version')
      const reply = reader.waitForResponse(endpoint + '/versions/restore')
      await pending.continue()
      expect((await reply).status()).toBe(409)
      await expect(reader.getByText('The object changed. Review its current version and try again.')).toBeVisible()
      await expect(review).toBeHidden()
      await expect(actions).toHaveCount(0)
      expect((await readHistory()).current_version_id).toBe(replacement)
    } finally {
      release.resolve()
      await reader.close()
    }
  })
}

for (const [action, first] of [
  ['Restore', 'Restore'],
  ['Permanently delete', 'Restore'],
  ['Permanently delete', 'Permanently delete'],
] as const) {
  test(`Trash retires the old marker for ${action} after another window completes ${first}`, async ({
    page,
    systemServer,
  }) => {
    const { current, newer, readHistory } = await prepareTrashHistory(page, systemServer.adminURL)
    const actions = page.getByRole('button', { name: `Actions for ${key}` })
    const other = await page.context().newPage()
    await other.goto(page.url())
    for (const [view, choice] of [
      [page, action],
      [other, first],
    ] as const) {
      await view.getByRole('button', { name: `Actions for ${key}` }).click()
      await view.getByRole('menuitem', { name: choice, exact: true }).click()
    }
    const restoring = action === 'Restore'
    const review = page.getByRole(restoring ? 'dialog' : 'alertdialog', {
      name: restoring ? 'Restore object' : 'Permanently delete object',
    })
    await expect(review).toContainText(key)
    await other.getByRole('button', { name: first, exact: true }).click()
    await expect(other.getByText('Trash is empty', { exact: true })).toBeVisible()
    await other.close()

    const refresh = Promise.withResolvers<void>()
    await page.route(endpoint + '/deleted?*', async (route) => {
      await refresh.promise
      await route.continue()
    })
    const path = endpoint + (restoring ? '/restore' : '/deleted/permanent-delete')
    const writes: unknown[] = []
    await page.route(path, (route) => {
      writes.push(route.request().postDataJSON())
      return route.continue()
    })
    try {
      const reply = page.waitForResponse(path)
      await review.getByRole('button', { name: action, exact: true }).click()
      expect((await reply).status()).toBe(first === 'Restore' ? 409 : 404)
      await expect(review).toBeHidden()
      await expect(actions).toHaveCount(0)
      await expect(page.getByText(`Could not ${action.toLowerCase()} ${key}`, { exact: true })).toBeVisible()
    } finally {
      refresh.resolve()
    }
    await expect(page.getByText('Trash is empty', { exact: true })).toBeVisible()
    const history = await readHistory()
    if (first === 'Restore') expect(history.current_version_id).toBe(newer)
    else expect(history.versions).toEqual([])
    expect(writes).toEqual([{ key, delete_marker_version_id: current }])
  })
}

test('a busy Trash deletion stays open for a manual retry', async ({ page, systemServer }) => {
  const { readHistory } = await prepareTrashHistory(page, systemServer.adminURL)
  const reason =
    'Storage work for one or more versions is still in progress or awaiting Filecoin confirmation. Check the related tasks, then try again.'
  await page.route(
    endpoint + '/deleted/permanent-delete',
    (route) => route.fulfill({ status: 409, json: { error: reason } }),
    {
      times: 1,
    }
  )
  await page.getByRole('button', { name: `Actions for ${key}` }).click()
  await page.getByRole('menuitem', { name: 'Permanently delete', exact: true }).click()
  const review = page.getByRole('alertdialog', { name: 'Permanently delete object' })
  const confirm = review.getByRole('button', { name: 'Permanently delete' })
  await confirm.click()
  await expect(review.getByRole('alert')).toContainText(reason)
  await expect(confirm).toBeEnabled()
  await confirm.click()
  await expect(page.getByText('Trash is empty', { exact: true })).toBeVisible()
  expect((await readHistory()).versions).toEqual([])
})

for (const [action, path, reviewKey] of [
  ['Restore as new version', '/versions/restore', key],
  ['Restore', '/restore', key],
  ['Delete', '?*', key],
  ['Permanently delete', '/deleted/permanent-delete', key],
  ['Restore as new version', '/versions/restore', 'unrelated.txt'],
] as const) {
  const sameKey = reviewKey === key
  test(`${action} ${sameKey ? 'retires the old' : 'preserves an unrelated'} deletion review before reads finish`, async ({
    page,
    systemServer,
  }) => {
    const { newer, older, moveToTrash, readHistory, startUpload, done } = await prepareDataVersions(
      page,
      systemServer.adminURL
    )
    const fromTrash = action === 'Restore' || action === 'Permanently delete'
    const versionRestore = action === 'Restore as new version'
    if (fromTrash) {
      await moveToTrash([key])
      await expect(page.getByText(`${key} moved to Trash`, { exact: true })).toBeVisible()
      await page.getByRole('tab', { name: 'Trash' }).click()
    } else if (!sameKey) {
      await startUpload([reviewKey], 'second contents')
      await done.click()
    }
    const first = Promise.withResolvers<Route>()
    await page.route(endpoint + path, (route) => {
      if (route.request().method() === 'GET') return route.continue()
      first.resolve(route)
    })
    if (versionRestore) {
      const history = await openVersions(page)
      await history.getByRole('button', { name: `Actions for ${older}` }).click()
    } else await page.getByRole('button', { name: `Actions for ${key}` }).click()
    await page.getByRole('menuitem', { name: action, exact: true }).click()
    await page.getByRole('button', { name: action === 'Delete' ? 'Delete object' : action, exact: true }).click()
    const pending = await first.promise
    await page.goBack()
    if (fromTrash) await expect(page.getByRole('tab', { name: 'Objects' })).toHaveAttribute('aria-selected', 'true')
    else await expect(page.getByRole('heading', { name: 'Buckets', exact: true })).toBeVisible()
    await page.goForward()
    if (versionRestore) {
      await page.getByRole('button', { name: `Actions for ${reviewKey}` }).click()
      await page.getByRole('menuitem', { name: 'Delete', exact: true }).click()
    } else {
      const history = await openVersions(page)
      await history.getByRole('button', { name: `Actions for ${newer}` }).click()
      await page.getByRole('menuitem', { name: 'Permanently delete' }).click()
    }
    const review = page.getByRole('alertdialog', {
      name: versionRestore ? 'Delete object' : 'Permanently delete version',
    })
    const submit = review.getByRole('button', { name: versionRestore ? 'Delete object' : 'Permanently delete' })
    await expect(submit).toBeEnabled()
    await expect(review.getByText('15 B', { exact: true })).toBeVisible()
    const release = Promise.withResolvers<void>()
    const reads: string[] = []
    const writes: string[] = []
    await page.route(endpoint + '**', async (route) => {
      const request = route.request()
      if (request.method() !== 'GET') {
        writes.push(request.url())
        return route.abort()
      }
      reads.push(new URL(request.url()).pathname)
      await release.promise
      await route.continue()
    })
    try {
      const reply = page.waitForResponse((response) => response.request() === pending.request())
      await pending.continue()
      const saved = await reply
      expect(saved.ok()).toBe(true)
      const list = `/api/v1/buckets/${bucket}/objects`
      await expect.poll(() => reads).toContain(fromTrash ? list + '/deleted' : list)
      const after = await readHistory()
      const receipt = await saved.json()
      if (versionRestore) {
        expect(receipt).toMatchObject({ key, source_version_id: older, version_id: after.current_version_id })
        expect(after.versions[0]?.size).toBe(5)
        expect(after.versions.slice(1).map((row) => row.version_id)).toEqual([newer, older])
      } else if (action === 'Restore') {
        expect(receipt).toMatchObject({ key, restored_version_id: newer })
        expect(after.current_version_id).toBe(newer)
      } else if (action === 'Delete') {
        expect(after.versions[0]).toMatchObject({
          version_id: receipt.delete_marker_version_id,
          is_delete_marker: true,
        })
      } else {
        expect(receipt).toMatchObject({ key, data_versions_deleted: 2, delete_markers_deleted: 1 })
        expect(after.versions).toEqual([])
      }
      if (sameKey) await expect(review).toBeHidden()
      else await expect(submit).toBeEnabled()
      expect(new Set(reads).size).toBe(reads.length)
    } finally {
      release.resolve()
    }
    if (versionRestore) {
      await expect(page.getByText('5 B', { exact: true })).toBeVisible()
      if (!sameKey) await expect(submit).toBeEnabled()
    } else {
      const history = page.getByRole('dialog', { name: 'Object versions' })
      if (action === 'Permanently delete') await expect(history.getByText('No versions found')).toBeVisible()
      else await expect(history.getByRole('button', { name: `Actions for ${older}` })).toBeVisible()
    }
    if (sameKey) await expect(review).toBeHidden()
    expect(writes).toEqual([])
  })
}

for (const timing of [
  'before reopening Trash',
  'after returning to Trash',
  'in another tab',
  'on page two in another tab',
  'before opening page two in another tab',
]) {
  test(`deleting the restore version ${timing} retires its label before Trash reloads`, async ({
    page,
    systemServer,
    context,
  }) => {
    const firstRead = timing === 'before opening page two in another tab'
    const paged = firstRead || timing === 'on page two in another tab'
    const { newer, older, current, readHistory } = await prepareTrashHistory(page, systemServer.adminURL, paged)
    const history = await openVersions(page, paged)
    const otherTab = timing === 'in another tab' || paged
    const returned = timing === 'after returning to Trash'
    const reader = otherTab ? await context.newPage() : page
    const release = Promise.withResolvers<void>()
    try {
      if (otherTab) {
        await reader.clock.install()
        await reader.route('**/api/v1/events', (route) => route.fulfill({ status: 204 }))
        await reader.goto(page.url())
        const open = await openVersions(reader, paged && !firstRead)
        if (firstRead) {
          await expect(open.getByText('Delete marker', { exact: true })).toHaveCount(50)
          await expect(reader.locator(`[aria-label="Restore version: ${newer}"]`)).toHaveCount(1)
        } else {
          await open.getByRole('button', { name: `Actions for ${newer}` }).click()
          await reader.getByRole('menuitem', { name: 'Restore as new version' }).click()
          await expect(reader.getByRole('button', { name: 'Restore as new version' })).toBeEnabled()
        }
      }
      const pending = Promise.withResolvers<Route>()
      await page.route(`${endpoint}/permanent-delete`, (route) => pending.resolve(route))
      await history.getByRole('button', { name: `Actions for ${newer}` }).click()
      await page.getByRole('menuitem', { name: 'Permanently delete' }).click()
      await page.getByRole('button', { name: 'Permanently delete', exact: true }).click()
      const request = await pending.promise
      const actions = reader.getByRole('button', { name: `Actions for ${key}` })
      const review = reader.getByRole('dialog', { name: 'Restore object' })
      const confirm = review.getByRole('button', { name: 'Restore', exact: true })
      async function openRestore() {
        await actions.click()
        await reader.getByRole('menuitem', { name: 'Restore', exact: true }).click()
        await expect(confirm).toBeEnabled()
      }
      if (returned) {
        await page.goBack()
        await expect(page.getByRole('tab', { name: 'Objects' })).toHaveAttribute('aria-selected', 'true')
        await page.goForward()
        await openRestore()
        await expect(review).toContainText('15 B')
      }
      let refreshing = false
      await reader.route(`${endpoint}/deleted?*`, async (route) => {
        refreshing = true
        await release.promise
        await route.continue()
      })
      await request.continue()
      await expect(page.getByText('Version permanently deleted', { exact: true })).toBeVisible()
      if (firstRead) await reader.getByRole('button', { name: 'Next', exact: true }).click()
      else if (otherTab) await reader.clock.fastForward(15_001)
      const remaining = await readHistory()
      expect(remaining.current_version_id).toBe(current)
      expect(remaining.versions.filter((v) => !v.is_delete_marker).map((v) => v.version_id)).toEqual([older])
      if (!returned) {
        const visible = reader.getByRole('dialog', { name: 'Object versions' })
        await expect(reader.getByRole('dialog', { name: 'Restore as new version' })).toBeHidden()
        await expect(visible.getByRole('button', { name: `Actions for ${newer}` })).toHaveCount(0)
        await expect(visible.getByRole('button', { name: `Actions for ${older}` })).toBeVisible()
        await visible.getByRole('button', { name: 'Close', exact: true }).click()
        await expect(visible).toBeHidden()
      }
      await expect(review).toBeHidden()
      await expect(actions).toHaveCount(0)
      await expect.poll(() => refreshing).toBe(true)
      release.resolve()
      await openRestore()
      await expect(review.locator(`[aria-label="Restore version: ${older}"]`)).toHaveCount(1)
      await expect(review.getByText('5 B', { exact: true })).toBeVisible()
      const restored = reader.waitForResponse(`${endpoint}/restore`)
      await confirm.click()
      const result = await restored
      expect(result.ok()).toBe(true)
      expect(await result.json()).toMatchObject({ key, restored_version_id: older })
      expect((await readHistory()).current_version_id).toBe(older)
    } finally {
      release.resolve()
      if (otherTab) await reader.close()
    }
  })
}

for (const first of ['history', 'object list']) {
  test(`object deletion reviews the replacement when the ${first} refreshes first`, async ({
    page,
    systemServer,
    context,
  }) => {
    const { bucketURL, uploadVersion, readHistory } = await prepareUploads(page, systemServer.adminURL)
    const original = await uploadVersion('first')
    const reader = await context.newPage()
    const release = Promise.withResolvers<void>()
    try {
      await reader.clock.install()
      await reader.route('**/api/v1/events', (route) => route.fulfill({ status: 204 }))
      await reader.goto(page.url())
      const actions = reader.getByRole('button', { name: `Actions for ${key}` })
      const row = reader.getByRole('row').filter({ has: actions })
      await expect(row.getByText('5 B', { exact: true })).toBeVisible()
      const history = await openVersions(reader)
      const current = history.getByRole('row').filter({ hasText: 'Current' })
      await expect(current.getByRole('button', { name: `Actions for ${original}` })).toBeVisible()
      const list = Promise.withResolvers<Route>()
      const versions = Promise.withResolvers<Route>()
      let reads = 0
      let deletes = 0
      await reader.route(`${endpoint}?*`, async (route) => {
        if (route.request().method() === 'DELETE') deletes++
        else if (++reads === 1) return list.resolve(route)
        else await release.promise
        await route.continue()
      })
      await reader.route(`${endpoint}/versions?*`, (route) => versions.resolve(route), { times: 1 })
      await reader.clock.fastForward(15_001)
      const [objects, details] = await Promise.all([list.promise, versions.promise])
      const old = first === 'history' ? objects : details
      const snapshot = await old.fetch()
      expect(snapshot.ok()).toBe(true)
      const replacement = await uploadVersion('second contents')
      expect(replacement).not.toBe(original)
      if (first === 'history') {
        await details.continue()
        await expect(current.getByRole('button', { name: `Actions for ${replacement}` })).toBeVisible()
      } else {
        await objects.continue()
        await expect(
          reader.locator('tr').filter({ has: reader.locator(`[aria-label="Actions for ${key}"]`) })
        ).toContainText('15 B')
      }
      await old.fulfill({ response: snapshot })
      await history.getByRole('button', { name: 'Close', exact: true }).click()
      await expect(history).toBeHidden()
      if (first === 'history') await expect(actions).toHaveCount(0)
      release.resolve()
      await expect(row.getByText('15 B', { exact: true })).toBeVisible()
      await actions.click()
      await reader.getByRole('menuitem', { name: 'Delete', exact: true }).click()
      const review = reader.getByRole('alertdialog', { name: 'Delete object' })
      await expect(review.getByText('15 B', { exact: true })).toBeVisible()
      expect(deletes).toBe(0)
      expect((await readHistory()).current_version_id).toBe(replacement)
      await review.getByRole('button', { name: 'Delete object' }).click()
      await expect(review).toBeHidden()
      expect(deletes).toBe(1)
      const trash = await reader.request.get(bucketURL + '/objects/deleted')
      expect(await trash.json()).toMatchObject({
        objects: [{ key, restore_version_id: replacement, restore_size: 15 }],
      })
    } finally {
      release.resolve()
      await reader.close()
    }
  })
}

test('a restore conflict requires a new review with the refreshed current version', async ({
  page,
  systemServer,
  context,
}) => {
  const { newer, current, readHistory, upload } = await prepareTrashHistory(page, systemServer.adminURL)
  const reader = await context.newPage()
  const release = Promise.withResolvers<void>()
  try {
    await reader.route('**/api/v1/events', (route) => route.fulfill({ status: 204 }))
    await reader.goto(page.url())
    const name = 'Restore as new version'
    const review = reader.getByRole('dialog', { name })
    const submit = review.getByRole('button', { name })
    const sourceActions = reader.getByRole('button', { name: `Actions for ${newer}` })
    async function reviewRestore(id: string) {
      await openVersions(reader)
      await sourceActions.click()
      await reader.getByRole('menuitem', { name }).click()
      await expect(review.locator(`[aria-label="Current version: ${id}"]`)).toHaveCount(1)
      await expect(submit).toBeEnabled()
    }
    const writes: unknown[] = []
    await reader.route(`${endpoint}/versions/restore`, (route) => {
      writes.push(route.request().postDataJSON())
      return route.continue()
    })
    await reviewRestore(current)
    await page.getByRole('tab', { name: 'Objects' }).click()
    await upload('replacement contents')
    const replacement = (await readHistory()).current_version_id
    if (!replacement || replacement === current) throw new Error('Missing replacement version')
    const held = []
    for (const path of ['deleted', 'versions']) {
      const pattern = `${endpoint}/${path}?*`
      await reader.route(pattern, async (route) => {
        await release.promise
        await route.continue()
      })
      held.push(reader.waitForRequest(pattern))
    }
    const conflict = reader.waitForResponse(`${endpoint}/versions/restore`)
    await submit.click()
    expect((await conflict).status()).toBe(409)
    await Promise.all(held)
    await expect(review).toBeHidden()
    await expect(reader.getByText('The object changed. Review its current version and try again.')).toBeVisible()
    await expect(sourceActions).toHaveCount(0)
    const original = { key, version_id: newer, expected_current_version_id: current }
    expect(writes).toEqual([original])
    release.resolve()
    await expect(reader.getByRole('button', { name: `Actions for ${replacement}` })).toBeVisible()
    await expect(reader.getByText('Trash is empty', { exact: true })).toBeVisible()
    await reader
      .getByRole('dialog', { name: 'Object versions' })
      .getByRole('button', { name: 'Close', exact: true })
      .click()
    await reader.getByRole('tab', { name: 'Objects' }).click()
    await reviewRestore(replacement)
    expect(writes).toEqual([original])
    const saved = reader.waitForResponse(`${endpoint}/versions/restore`)
    await submit.click()
    const result = await saved
    expect(result.ok()).toBe(true)
    expect(writes).toEqual([original, { ...original, expected_current_version_id: replacement }])
    expect((await readHistory()).current_version_id).toBe((await result.json()).version_id)
  } finally {
    release.resolve()
    await reader.close()
  }
})

async function leaveBatchRunning(page: Page, adminURL: string, trash: boolean, firstKey: string, originals = [key]) {
  const { bucketURL, startUpload, moveToTrash, done } = await prepareUploads(page, adminURL)
  await startUpload(originals, 'before')
  await done.click()
  if (trash) await moveToTrash(originals)

  const first = Promise.withResolvers<Route>()
  const second = Promise.withResolvers<Route>()
  const sent: string[] = []
  await page.route(`${endpoint}/upload?*`, (route) => {
    sent.push(new URL(route.request().url()).searchParams.get('key') ?? '')
    if (sent.length === 1) first.resolve(route)
    else second.resolve(route)
  })
  async function complete(route: Route): Promise<ObjectUploadResponse> {
    const response = page.waitForResponse(route.request().url())
    await route.continue()
    const uploaded = await response
    expect(uploaded.ok()).toBe(true)
    return uploaded.json()
  }
  const batch = [firstKey, 'remaining.txt']
  await startUpload(batch, 'fresh contents')
  const request = await first.promise
  await page.goBack()
  await expect(page.getByRole('heading', { name: 'Buckets', exact: true })).toBeVisible()

  return {
    bucketURL,
    async acceptFirst() {
      const saved = await complete(request)
      await second.promise
      return saved
    },
    async finish() {
      const saved = await complete(await second.promise)
      expect(sent).toEqual(batch)
      return saved
    },
  }
}

for (const view of ['Objects', 'Trash']) {
  test(`${view} discards a delayed first read after the first upload replaces a key`, async ({
    page,
    systemServer,
  }) => {
    await page.clock.install()
    const trash = view === 'Trash'
    const other = 'retained.txt'
    const batch = await leaveBatchRunning(page, systemServer.adminURL, trash, key, [key, other])
    if (!trash) await page.clock.fastForward(6 * 60_000)
    const deletions: string[] = []
    page.on('request', (request) => {
      if (request.method() === 'DELETE' || request.url().includes('/permanent-delete')) deletions.push(request.url())
    })
    const initial = Promise.withResolvers<Route>()
    const refresh = Promise.withResolvers<void>()
    let reads = 0
    await page.route(endpoint + (trash ? '/deleted?*' : '?*'), async (route) => {
      if (route.request().method() === 'GET') {
        if (++reads === 1) return initial.resolve(route)
        await refresh.promise
      }
      await route.continue()
    })
    await page.goForward()
    if (trash) await page.getByRole('tab', { name: 'Trash' }).click()
    const first = await initial.promise
    await expect(page.getByRole('status', { name: 'Loading', exact: true })).toBeVisible()
    const snapshot = await first.fetch()
    expect(snapshot.ok()).toBe(true)
    expect((await snapshot.json()).objects).toContainEqual(
      expect.objectContaining({ key, [trash ? 'restore_size' : 'size']: 6 })
    )
    const accepted = await batch.acceptFirst()
    expect(accepted).toMatchObject({ key, size: 14 })
    const actions = page.getByRole('button', { name: `Actions for ${key}` })
    const row = page.getByRole('row').filter({ has: actions })
    try {
      await first.fulfill({ response: snapshot })
      await expect.poll(async () => reads > 1 || (await actions.isVisible())).toBe(true)
      expect(await row.filter({ hasText: '6 B' }).count()).toBe(0)
      expect(reads).toBeGreaterThan(1)
    } finally {
      refresh.resolve()
    }
    await expect(page.getByRole('button', { name: `Actions for ${other}` })).toBeVisible()
    if (trash) await expect(actions).toHaveCount(0)
    else await expect(row).toContainText('14 B')
    await batch.finish()
    await expect(page.getByText(trash ? '2 objects' : '3 objects', { exact: true })).toHaveCount(1)
    expect(deletions).toEqual([])
  })
}

for (const [view, title, firstKey] of [
  ['Objects', 'Delete object', key],
  ['Trash', 'Permanently delete object', key],
  ['Versions', 'Permanently delete version', key],
  ['Versions', 'Restore as new version', key],
  ['Objects', 'Delete object', 'unrelated.txt'],
] as const) {
  const replaced = firstKey === key
  test(`${title} ${replaced ? 'closes for a replacement' : 'stays open for unrelated keys'} after Back while the batch is pending`, async ({
    page,
    systemServer,
  }) => {
    const batch = await leaveBatchRunning(page, systemServer.adminURL, view !== 'Objects', firstKey)
    const actions = page.getByRole('button', { name: `Actions for ${key}` })
    await page.goForward()
    if (view !== 'Objects') await page.getByRole('tab', { name: 'Trash' }).click()
    await actions.click()
    const versions = page.getByRole('dialog', { name: 'Object versions' })
    if (view === 'Versions') {
      await page.getByRole('menuitem', { name: 'Versions' }).click()
      await versions.getByRole('button', { name: /Actions for/ }).click()
    }
    const restoring = title === 'Restore as new version'
    const item = view === 'Objects' ? 'Delete' : restoring ? title : 'Permanently delete'
    await page.getByRole('menuitem', { name: item, exact: true }).click()
    const review = page.getByRole(restoring ? 'dialog' : 'alertdialog', { name: title })
    const submit = review.getByRole('button', { name: view === 'Objects' ? title : item, exact: true })
    await expect(submit).toBeEnabled()

    const refresh = Promise.withResolvers<void>()
    for (const path of ['?*', '/deleted?*', '/versions?*']) {
      await page.route(endpoint + path, async (route) => {
        if (route.request().method() === 'GET') await refresh.promise
        await route.continue()
      })
    }
    const accepted = await batch.acceptFirst()
    try {
      if (replaced) await expect(review).toBeHidden()
      else await expect(submit).toBeEnabled()
    } finally {
      refresh.resolve()
    }
    const last = await batch.finish()
    await expect(page.getByText(replaced ? '2 objects' : '3 objects', { exact: true })).toHaveCount(1)
    if (view !== 'Objects') {
      await expect(page.getByText('Trash is empty', { exact: true })).toBeVisible()
      await expect(page).toHaveURL(/tab=trash/)
    }
    if (view === 'Versions')
      await expect(versions.getByRole('button', { name: `Actions for ${accepted.version_id}` })).toBeVisible()
    if (!replaced) await expect(submit).toBeEnabled()
    const response = await page.request.get(batch.bucketURL + '/objects')
    expect(response.ok()).toBe(true)
    const objects: ObjectListResponse = await response.json()
    for (const result of [accepted, last]) {
      expect(objects.objects).toContainEqual(
        expect.objectContaining({ key: result.key, current_version_id: result.version_id })
      )
    }
  })
}

test('a successful restore from Trash keeps history open on the returned version', async ({ page, systemServer }) => {
  const { review } = await openReview(page, systemServer.adminURL, 'restore')
  const requests: unknown[] = []
  const restoring = Promise.withResolvers<Route>()
  await page.route(`${endpoint}/versions/restore`, (route) => {
    requests.push(route.request().postDataJSON())
    if (requests.length === 1) return restoring.resolve(route)
    return route.fulfill({ status: 409, json: { code: 'object_version_already_current', error: 'same data' } })
  })
  const submit = review.getByRole('button', { name: 'Restore as new version' })
  await submit.click()
  const request = await restoring.promise
  await page.route(`${endpoint}/deleted?*`, (route) => route.fulfill({ json: { objects: [], has_more: false } }))
  await page.route(`${endpoint}/versions?*`, (route) =>
    route.fulfill({ json: history('restored', ['restored', marker, source, 'older']) })
  )
  await page.clock.fastForward(15_001)
  await expect(review).toBeHidden()
  const versions = page.getByRole('dialog', { name: 'Object versions' })
  await expect(versions.getByRole('row').filter({ hasText: 'Current' })).toContainText('restored')
  await expect(versions.getByText('Delete marker', { exact: true })).toBeVisible()
  const refresh = Promise.withResolvers<void>()
  await page.route(`${endpoint}/versions?*`, async (route) => {
    await refresh.promise
    await route.fulfill({ json: history('restored', ['restored', marker, source, 'older']) })
  })
  try {
    await request.fulfill({ json: { key, source_version_id: source, version_id: 'restored' } })
    await expect(page.getByText('Version restored as the current version')).toBeVisible()
    await expect(versions.getByText('Delete marker', { exact: true })).toBeVisible()
    await versions.getByRole('button', { name: `Actions for ${source}` }).click()
  } finally {
    refresh.resolve()
  }
  await page.getByRole('menuitem', { name: 'Restore as new version' }).click()
  await submit.click()
  await expect(review).toContainText('This version already matches the current object')
  await expect(submit).toBeDisabled()
  expect(requests).toEqual([
    { key, version_id: source, expected_current_version_id: marker },
    { key, version_id: source, expected_current_version_id: 'restored' },
  ])
})

for (const action of ['Restore as new version', 'Permanently delete']) {
  test(`${action} only blocks the pending version after Back and Forward`, async ({ page, systemServer }) => {
    const { newer, older, current, readHistory } = await prepareTrashHistory(page, systemServer.adminURL)
    const first = Promise.withResolvers<Route>()
    const writes: string[] = []
    await page.route(`${endpoint}/**`, (route) => {
      if (route.request().method() !== 'POST') return route.continue()
      writes.push(route.request().postDataJSON().version_id)
      if (writes.length === 1) return first.resolve(route)
      return route.continue()
    })
    const versions = await openVersions(page)
    const actions = (id: string) => versions.getByRole('button', { name: `Actions for ${id}` })
    const selected = page.getByRole('menuitem', { name: action })
    const restore = page.getByRole('menuitem', { name: 'Restore as new version' })
    const remove = page.getByRole('menuitem', { name: 'Permanently delete' })
    await actions(newer).click()
    await selected.click()
    await page.getByRole('button', { name: action, exact: true }).click()
    const pending = await first.promise
    await page.goBack()
    await expect(page.getByRole('tab', { name: 'Objects' })).toHaveAttribute('aria-selected', 'true')
    await page.goForward()
    await openVersions(page)
    await actions(newer).click()
    await expect(restore).toBeDisabled()
    await expect(remove).toBeDisabled()
    await page.keyboard.press('Escape')
    await expect(restore).toBeHidden()
    await actions(older).click()
    await expect(restore).toBeEnabled()
    await remove.click()
    await page.getByRole('button', { name: 'Permanently delete', exact: true }).click()
    await expect(page.getByText('Version permanently deleted')).toBeVisible()
    expect((await readHistory()).versions.map((item) => item.version_id)).toEqual([current, newer])
    await actions(newer).click()
    await expect(selected).toBeDisabled()
    await pending.fulfill({ status: 503, json: {} })
    await expect(selected).toBeEnabled()
    await expect(page.locator('[data-sonner-toast][data-type=error]')).toContainText(newer)
    expect(writes).toEqual([newer, older])
  })
}

for (const change of ['poll', 'navigation']) {
  test(`a pending object deletion stays with its original key after ${change}`, async ({ page, systemServer }) => {
    await page.clock.install()
    const { startUpload, done, readHistory } = await prepareUploads(page, systemServer.adminURL)
    const other = 'other.txt'
    await startUpload([key, other], 'contents')
    await done.click()
    const first = Promise.withResolvers<Route>()
    const writes: string[] = []
    await page.route(endpoint + '?*', (route) => {
      if (route.request().method() !== 'DELETE') return route.continue()
      writes.push(new URL(route.request().url()).searchParams.get('key') ?? '')
      if (writes.length === 1) return first.resolve(route)
      return route.continue()
    })
    const actions = (file: string) => page.getByRole('button', { name: `Actions for ${file}` })
    const remove = page.getByRole('menuitem', { name: 'Delete', exact: true })
    const review = page.getByRole('alertdialog', { name: 'Delete object' })
    const confirm = review.getByRole('button', { name: 'Delete object' })
    await actions(key).click()
    await remove.click()
    await confirm.click()
    const request = await first.promise
    if (change === 'navigation') {
      await page.goBack()
      await expect(page.getByRole('heading', { name: 'Buckets', exact: true })).toBeVisible()
      await page.goForward()
      await actions(key).click()
      await expect(remove).toBeDisabled()
      await page.keyboard.press('Escape')
    }
    const result = await request.fetch()
    expect(result.ok()).toBe(true)
    await page.clock.fastForward(15_001)
    await expect(actions(key)).toHaveCount(0)
    await expect(review).toBeHidden()
    await actions(other).click()
    await remove.click()
    await expect(confirm).toBeEnabled()
    await expect(review.getByRole('button', { name: 'Cancel' })).toBeEnabled()
    const error = page.getByText('Could not delete ' + key, { exact: true })
    if (change === 'poll') {
      await request.abort('connectionreset')
      await expect(error).toBeVisible()
      await expect(review.getByRole('alert')).toHaveCount(0)
    }
    await confirm.click()
    await expect(page.getByText(other + ' moved to Trash')).toBeVisible()
    if (change === 'navigation') {
      await request.abort('connectionreset')
      await expect(error).toBeVisible()
    }
    expect(writes).toEqual([key, other])
    expect((await readHistory()).versions.filter((version) => version.is_delete_marker)).toHaveLength(1)
  })
}

for (const name of ['Restore', 'Permanently delete']) {
  test(`a disappearing Trash row does not block another ${name} action`, async ({ page, systemServer }) => {
    await page.clock.install()
    const other = { ...deleted, key: 'other.txt', delete_marker_version_id: 'marker-b', restore_version_id: 'other' }
    let objects = [deleted, other]
    await page.route(`${endpoint}/deleted?*`, (route) => route.fulfill({ json: { objects, has_more: false } }))
    const first = Promise.withResolvers<Route>()
    const second = Promise.withResolvers<Route>()
    const writes: unknown[] = []
    const hold = (route: Route) => {
      writes.push(route.request().postDataJSON())
      if (writes.length === 1) first.resolve(route)
      else second.resolve(route)
    }
    await page.route(`${endpoint}/restore`, hold)
    await page.route(`${endpoint}/deleted/permanent-delete`, hold)
    await createOwnedBucket(page, systemServer.adminURL, bucket)
    await page.getByRole('tab', { name: 'Trash' }).click()
    const actions = page.getByRole('button', { name: `Actions for ${key}` })
    await actions.click()
    await page.getByRole('menuitem', { name: 'Restore', exact: true }).click()
    await page.getByRole('button', { name: 'Restore', exact: true }).click()
    const requestA = await first.promise
    objects = [other]
    await page.clock.fastForward(15_001)
    await expect(page.getByRole('dialog', { name: 'Restore object' })).toBeHidden()
    await page.getByRole('button', { name: 'Actions for other.txt' }).click()
    await page.getByRole('menuitem', { name, exact: true }).click()
    await page.getByRole('button', { name, exact: true }).click()
    await expect.poll(() => writes.length).toBe(2)
    const requestB = await second.promise
    expect(writes).toEqual([
      { key, delete_marker_version_id: marker },
      { key: other.key, delete_marker_version_id: other.delete_marker_version_id },
    ])
    objects = [deleted]
    await requestB.fulfill({ json: { key: other.key } })
    await expect(
      page.getByText(name === 'Restore' ? 'other.txt restored' : 'other.txt permanently deleted')
    ).toBeVisible()
    if (name === 'Restore') {
      await page.getByRole('tab', { name: 'Settings' }).click()
      await page.getByRole('tab', { name: 'Trash' }).click()
    }
    await actions.click()
    await expect(page.getByRole('menuitem', { name: 'Restore', exact: true })).toBeDisabled()
    await expect(page.getByRole('menuitem', { name: 'Permanently delete' })).toBeDisabled()
    await page.keyboard.press('Escape')
    objects = []
    await requestA.fulfill({ json: { key, restored_version_id: source } })
    await expect(page.getByText('sample.txt restored')).toBeVisible()
    await expect(page.getByText('Trash is empty', { exact: true })).toBeVisible()
    expect(writes).toHaveLength(2)
  })
}

test('closing the last object view aborts the list, version history and warning reads', async ({
  page,
  systemServer,
}) => {
  await page.clock.install()
  const listing = `${endpoint}?*`
  const versions = `${endpoint}/versions?*`
  const detail = `${endpoint}/status-detail?*`
  const held: Route[] = []
  const canceled: string[] = []
  page.on('requestfailed', (request) => canceled.push(request.url()))
  const hold = (route: Route) => {
    held.push(route)
  }
  const item: ObjectItem = {
    id: 1,
    key,
    current_version_id: source,
    size: 16,
    state: 'failed',
    status: 'warning',
    location: { cache: true, filecoin: false },
    content_type: 'text/plain',
    etag: 'etag',
    created_at: timestamp,
    updated_at: timestamp,
  }
  await page.route(listing, hold)
  await page.route(versions, hold)
  await page.route(detail, hold)
  await createOwnedBucket(page, systemServer.adminURL, bucket)
  await expect.poll(() => held.length).toBe(1)
  await page.getByRole('tab', { name: 'Trash' }).click()
  await expect.poll(() => canceled).toContain(held[0]?.request().url())
  await page.route(listing, (route) => route.fulfill({ json: { objects: [item], folders: [], has_more: false } }))
  await page.getByRole('tab', { name: 'Objects' }).click()
  const actions = page.getByRole('button', { name: `Actions for ${key}` })
  const openHistory = async () => {
    await actions.click()
    await page.getByRole('menuitem', { name: 'Versions' }).click()
    await expect(page.getByRole('dialog', { name: 'Object versions' })).toBeVisible()
  }
  await openHistory()
  await expect.poll(() => held.length).toBe(2)
  await page.keyboard.press('Escape')
  await expect.poll(() => canceled).toContain(held[1]?.request().url())
  await page.route(versions, (route) => route.fulfill({ json: history(source, [source]) }))
  await openHistory()
  await expect(page.getByRole('button', { name: `Actions for ${source}` })).toBeVisible()
  await page.keyboard.press('Escape')
  await page.getByRole('button', { name: 'Needs attention status' }).hover()
  await expect.poll(() => held.length).toBe(3)
  await page.keyboard.press('Escape')
  await expect.poll(() => canceled).toContain(held[2]?.request().url())
  await page.clock.fastForward(15_001)
  expect(held).toHaveLength(3)
})
