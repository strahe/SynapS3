import { buffer } from 'node:stream/consumers'
import type { Locator, Route } from '@playwright/test'
import type { ObjectItem, ObjectVersionListResponse, UploadTransferProgress } from '../src/api/client'
import { createOwnedBucket, expect, holdAdminEvent, test } from './fixtures'

test('each file posts once and only retryable failures are sent again on request', async ({ page, systemServer }) => {
  await createOwnedBucket(page, systemServer.adminURL, 'upload-attempts-e2e')
  await page.getByRole('button', { name: 'Upload files', exact: true }).first().click()
  const upload = page.getByRole('dialog', { name: 'Upload files' })
  const file = (name: string) => ({ name, mimeType: 'text/plain', buffer: Buffer.from(name) })
  const longKey = '文'.repeat(342)
  const sent: string[] = []
  let dropped = false
  await page.route('**/api/v1/buckets/upload-attempts-e2e/objects/upload?*', async (route) => {
    const request = route.request()
    const key = new URL(request.url()).searchParams.get('key')
    if (!key) throw new Error('Missing upload target')
    expect(request.method()).toBe('POST')
    expect(await request.headerValue('X-SynapS3-CSRF')).toBeTruthy()
    expect(await request.headerValue('content-type')).toBe('text/plain')
    expect(request.postDataBuffer()).toEqual(file(key).buffer)
    sent.push(key)
    if (key === 'too-large.txt') {
      return route.fulfill({ status: 413, body: 'proxy rejected the request' })
    }
    if (key === 'interrupted.txt' && !dropped) {
      const response = await route.fetch()
      expect(response.ok()).toBe(true)
      dropped = true
      return route.abort('connectionreset')
    }
    return route.continue()
  })

  await upload
    .getByLabel('Files')
    .setInputFiles([
      file('first.txt'),
      file('duplicate.txt'),
      file('duplicate.txt'),
      file(longKey),
      file('interrupted.txt'),
      file('too-large.txt'),
    ])
  await upload.getByRole('button', { name: 'Upload', exact: true }).click()
  const retry = upload.getByRole('button', { name: 'Retry failed', exact: true })
  await expect(retry).toBeEnabled()
  const versionWarning = upload.getByText(/retrying it may create a new version/i)
  await expect(versionWarning).toBeVisible()
  await expect(upload.getByText('Uploaded', { exact: true })).toHaveCount(1)
  await expect(upload.getByText('Failed', { exact: true })).toHaveCount(5)
  await expect(upload.getByText(/proxy rejected the request|413/)).toHaveCount(0)
  const initial = ['first.txt', longKey, 'interrupted.txt', 'too-large.txt']
  expect(sent).toEqual(initial)
  await retry.click()
  await expect(upload.getByText('Uploaded', { exact: true })).toHaveCount(2)
  expect(sent).toEqual([...initial, 'interrupted.txt'])
  await expect(retry).toHaveCount(0)
  await expect(versionWarning).toHaveCount(0)
  await expect(upload.getByText('Failed', { exact: true })).toHaveCount(4)
  const versions = new URL(
    '/api/v1/buckets/upload-attempts-e2e/objects/versions?key=interrupted.txt',
    systemServer.adminURL
  )
  const response = await page.request.get(versions.href)
  expect(response.ok()).toBe(true)
  expect((await response.json()).versions).toHaveLength(2)
})

test('an object can be restored from Trash or permanently removed after confirmation', async ({
  page,
  systemServer,
}) => {
  await createOwnedBucket(page, systemServer.adminURL, 'trash-e2e')
  const file = { name: 'sample.txt', mimeType: 'text/plain', buffer: Buffer.from('restore me') }
  for (const buffer of [Buffer.from('first'), Buffer.from('second'), file.buffer]) {
    await page.getByRole('button', { name: 'Upload files', exact: true }).first().click()
    const upload = page.getByRole('dialog', { name: 'Upload files' })
    await upload.getByLabel('Files').setInputFiles({ ...file, buffer })
    await upload.getByRole('button', { name: 'Upload', exact: true }).click()
    await upload.getByRole('button', { name: 'Done' }).click()
  }
  const actions = page.getByRole('button', { name: 'Actions for sample.txt' })
  async function confirmOnce(review: Locator, label: string) {
    const pending = Promise.withResolvers<Route>()
    const pattern = '**/api/v1/buckets/trash-e2e/objects**'
    let writes = 0
    const hold = (route: Route) => {
      if (route.request().method() === 'GET') return route.continue()
      if (++writes > 1) return route.abort()
      pending.resolve(route)
    }
    await page.route(pattern, hold)
    const submit = review.getByRole('button', { name: new RegExp(`^(?:Loading )?${label}$`) })
    await submit.dblclick()
    const request = await pending.promise
    await expect(submit).toBeDisabled()
    await expect(review.getByRole('button', { name: 'Cancel' })).toBeDisabled()
    await page.keyboard.press('Escape')
    await page.mouse.click(5, 5)
    await expect(review).toBeVisible()
    await request.continue()
    await page.unroute(pattern, hold)
    await expect(review).toBeHidden()
    expect(writes).toBe(1)
  }
  const moveToTrash = async () => {
    await actions.click()
    await page.getByRole('menuitem', { name: 'Delete', exact: true }).click()
    const review = page.getByRole('alertdialog', { name: 'Delete object' })
    await confirmOnce(review, 'Delete object')
    await expect(page.getByText('No objects yet', { exact: true })).toBeVisible()
    await page.getByRole('tab', { name: 'Trash' }).click()
    await actions.click()
  }
  await moveToTrash()
  await page.getByRole('menuitem', { name: 'Restore', exact: true }).click()
  const restore = page.getByRole('dialog', { name: 'Restore object' })
  await confirmOnce(restore, 'Restore')
  await expect(page.getByText('Trash is empty', { exact: true })).toBeVisible()
  await page.getByRole('tab', { name: 'Objects' }).click()
  await actions.click()
  const download = page.waitForEvent('download')
  await page.getByRole('menuitem', { name: /Download/ }).click()
  const contents = await (await download).createReadStream()
  expect(await buffer(contents)).toEqual(file.buffer)

  // Permanent deletion is unavailable while any retained version is still being stored.
  const versions = new URL('/api/v1/buckets/trash-e2e/objects/versions?key=sample.txt', systemServer.adminURL)
  async function readVersions(): Promise<ObjectVersionListResponse> {
    const response = await page.request.get(versions.href)
    expect(response.ok()).toBe(true)
    return response.json()
  }
  await expect
    .poll(
      async () => {
        const data = await readVersions()
        return data.versions.filter((item) => !item.is_delete_marker && item.state === 'stored').length
      },
      { timeout: 30_000 }
    )
    .toBe(3)
  await moveToTrash()
  const before = await readVersions()
  expect(before.versions).toHaveLength(4)
  expect(before.versions[0]).toMatchObject({ is_current: true, is_delete_marker: true })
  const target = before.versions.at(-1)
  if (!target || target.is_delete_marker) throw new Error('Missing oldest data version')
  await page.getByRole('menuitem', { name: 'Versions' }).click()
  const history = page.getByRole('dialog', { name: 'Object versions' })
  const versionActions = history.getByRole('button', { name: `Actions for ${target.version_id}` })
  await versionActions.click()
  await page.getByRole('menuitem', { name: 'Permanently delete', exact: true }).click()
  const deleteVersion = page.getByRole('alertdialog', { name: 'Permanently delete version' })
  await confirmOnce(deleteVersion, 'Permanently delete')
  await expect(versionActions).toHaveCount(0)
  const after = await readVersions()
  expect(after.current_version_id).toBe(before.current_version_id)
  expect(after.versions.map((item) => item.version_id)).toEqual(
    before.versions.slice(0, -1).map((item) => item.version_id)
  )
  await history.getByRole('button', { name: 'Close', exact: true }).click()
  await actions.click()
  await page.getByRole('menuitem', { name: 'Permanently delete', exact: true }).click()
  const purge = page.getByRole('alertdialog', { name: 'Permanently delete object' })
  await confirmOnce(purge, 'Permanently delete')
  await expect(page.getByText('Trash is empty', { exact: true })).toBeVisible()
  await page.reload()
  await expect(page.getByText('Trash is empty', { exact: true })).toBeVisible()
  const objects = await page.request.get(new URL('/api/v1/buckets/trash-e2e/objects', systemServer.adminURL).href)
  expect(objects.ok()).toBe(true)
  expect(await objects.json()).toMatchObject({ objects: [], has_more: false })
  expect(await readVersions()).toEqual({ versions: [], has_more: false })
})

test('browser Back inside a bucket keeps in-flight uploads on the original prefix', async ({ page, systemServer }) => {
  const name = 'upload-location-e2e'
  const endpoint = `**/api/v1/buckets/${name}/objects`
  await page.route(`${endpoint}?*`, (route) => {
    const folder = { name: 'archive/', prefix: 'archive/' }
    const inside = new URL(route.request().url()).searchParams.has('prefix')
    return route.fulfill({ json: { objects: [], folders: inside ? [] : [folder], has_more: false } })
  })
  let first: Route | undefined
  const sent: string[] = []
  await page.route(`${endpoint}/upload?*`, (route) => {
    sent.push(new URL(route.request().url()).searchParams.get('key') ?? '')
    if (sent.length === 1) {
      first = route
      return
    }
    return route.fulfill({ json: { key: sent.at(-1), version_id: 'second' } })
  })
  await createOwnedBucket(page, systemServer.adminURL, name)
  const previous = new URL(`/buckets/${name}?marker=before`, systemServer.adminURL)
  await page.goto(previous.href)
  await page.getByRole('button', { name: 'archive/', exact: true }).click()
  await expect(page).toHaveURL(/prefix=archive/i)
  await page.getByRole('button', { name: 'Upload files', exact: true }).first().click()
  const upload = page.getByRole('dialog', { name: 'Upload files' })
  await upload
    .getByLabel('Files')
    .setInputFiles(['one.txt', 'two.txt'].map((name) => ({ name, mimeType: 'text/plain', buffer: Buffer.from(name) })))
  await upload.getByRole('button', { name: 'Upload', exact: true }).click()
  await expect.poll(() => sent).toEqual(['archive/one.txt'])
  await page.goBack()
  await expect(page).toHaveURL(previous.href)
  await expect(upload).toContainText('archive/')
  if (!first) throw new Error('First upload did not start')
  await first.fulfill({ json: { key: sent[0], version_id: 'first' } })
  await expect(upload.getByText('Uploaded', { exact: true })).toHaveCount(2)
  await upload.getByRole('button', { name: 'Done' }).click()
  await expect(page).toHaveURL(previous.href)
  await expect(page.getByRole('button', { name: 'archive/', exact: true })).toBeVisible()
  expect(sent).toEqual(['archive/one.txt', 'archive/two.txt'])
})

test('a delayed object poll keeps newer upload progress until the next attempt', async ({ page, systemServer }) => {
  await page.clock.install()
  const sendEvent = await holdAdminEvent(page)
  const name = 'upload-progress-e2e'
  const endpoint = `**/api/v1/buckets/${name}/objects?*`
  const start = Date.now()
  const progress = (attempt: number, percent: number, elapsed: number): UploadTransferProgress => ({
    scope: 'ingress_store',
    attempt,
    uploaded_bytes: percent,
    total_bytes: 100,
    percent,
    done: false,
    updated_at: new Date(start + elapsed).toISOString(),
  })
  const created = new Date(start - 120_000).toISOString()
  const item: ObjectItem = {
    id: 1,
    key: 'progress.txt',
    current_version_id: '01J000000000000000PROG01',
    size: 100,
    state: 'uploading',
    status: 'uploading',
    location: { cache: true, filecoin: false },
    content_type: 'text/plain',
    etag: 'etag',
    created_at: created,
    updated_at: created,
    progress: progress(1, 10, 0),
  }
  let release!: () => void
  const delayed = new Promise<void>((resolve) => {
    release = resolve
  })
  let delayPoll = false
  await page.route(endpoint, async (route) => {
    expect(route.request().method()).toBe('GET')
    if (delayPoll) await delayed
    await route.fulfill({ json: { objects: [item], folders: [], has_more: false } })
  })
  await createOwnedBucket(page, systemServer.adminURL, name)
  const row = page.getByRole('row').filter({ has: page.getByRole('button', { name: 'Actions for progress.txt' }) })
  const ring = row.getByRole('progressbar', { name: 'Upload progress' })
  await expect(ring).toHaveAttribute('aria-valuenow', '10')
  await expect(row).toContainText('2m ago')

  delayPoll = true
  item.updated_at = new Date(start + 15_000).toISOString()
  const poll = page.waitForRequest(endpoint)
  await page.clock.fastForward(15_001)
  await poll
  await sendEvent({
    topic: 'upload_progress_updated',
    content_id: 11,
    task_id: 202,
    version_id: item.current_version_id,
    bucket_name: name,
    object_key: item.key,
    progress: progress(1, 80, 16_000),
  })
  await expect(ring).toHaveAttribute('aria-valuenow', '80')
  release()
  await expect(row).toContainText('just now')
  await expect(ring).toHaveAttribute('aria-valuenow', '80')

  item.progress = progress(2, 5, 30_000)
  await page.clock.fastForward(15_001)
  await expect(ring).toHaveAttribute('aria-valuenow', '5')
})

test('a replacement at the same key invalidates the open delete confirmation', async ({ page, systemServer }) => {
  const sendEvent = await holdAdminEvent(page)
  const name = 'changing-target-e2e'
  const item: ObjectItem = {
    id: 1,
    key: 'same-key.txt',
    current_version_id: 'first',
    size: 12,
    status: 'success',
    state: 'stored',
    location: { cache: true, filecoin: true },
    content_type: 'text/plain',
    etag: 'first',
    created_at: '2026-10-03T00:00:00Z',
    updated_at: '2026-10-03T00:00:00Z',
  }
  let deletes = 0
  await page.route(`**/api/v1/buckets/${name}/objects?*`, (route) => {
    if (route.request().method() === 'DELETE') {
      deletes++
      return route.abort()
    }
    return route.fulfill({ json: { objects: [item], folders: [], has_more: false } })
  })
  await createOwnedBucket(page, systemServer.adminURL, name)
  const actions = page.getByRole('button', { name: 'Actions for same-key.txt' })
  await actions.click()
  await page.getByRole('menuitem', { name: 'Delete', exact: true }).click()
  const review = page.getByRole('alertdialog', { name: 'Delete object' })
  await expect(review).toContainText('12 B')
  item.current_version_id = 'second'
  item.size = 32
  item.etag = 'second'
  await sendEvent({
    topic: 'upload_state_changed',
    task_id: 202,
    task_type: 'upload_plan',
    status: 'completed',
    subject_type: 'storage_content',
    subject_key: '128',
  })
  await expect(review).toBeHidden()
  await expect(page.getByRole('row').filter({ has: actions })).toContainText('32 B')
  expect(deletes).toBe(0)
})
