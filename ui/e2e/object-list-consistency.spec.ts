import type { Route } from '@playwright/test'
import type { ObjectUploadResponse, ObjectVersionListResponse } from '../src/api/client'
import { createOwnedBucket, expect, test } from './fixtures'

test('Back to a cached Trash prefix respects changed and missing entries at the root', async ({
  page,
  systemServer,
  context,
}) => {
  const bucket = 'trash-prefix-e2e'
  const key = 'archive/report.txt'
  const endpoint = `/api/v1/buckets/${bucket}/objects`
  const versions = new URL(`${endpoint}/versions?key=${encodeURIComponent(key)}`, systemServer.adminURL)
  async function history(): Promise<ObjectVersionListResponse> {
    const response = await page.request.get(versions.href)
    expect(response.ok()).toBe(true)
    return response.json()
  }
  await page.route('**/api/v1/events', (route) => route.fulfill({ status: 204 }))
  await createOwnedBucket(page, systemServer.adminURL, bucket)
  await page.goto(new URL(`/buckets/${bucket}?prefix=archive%2F`, systemServer.adminURL).href)
  async function upload(body: string) {
    await page.getByRole('button', { name: 'Upload files', exact: true }).first().click()
    const dialog = page.getByRole('dialog', { name: 'Upload files' })
    await dialog
      .getByLabel('Files')
      .setInputFiles({ name: 'report.txt', mimeType: 'text/plain', buffer: Buffer.from(body) })
    const response = page.waitForResponse(`**${endpoint}/upload?*`)
    await dialog.getByRole('button', { name: 'Upload', exact: true }).click()
    await dialog.getByRole('button', { name: 'Done' }).click()
    const saved: ObjectUploadResponse = await (await response).json()
    return saved.version_id
  }
  const older = await upload('first')
  const newer = await upload('second contents')
  await expect
    .poll(async () => (await history()).versions.filter((v) => v.state === 'stored').length, {
      timeout: 30_000,
    })
    .toBe(2)
  const actions = page.getByRole('button', { name: `Actions for ${key}` })
  await actions.click()
  await page.getByRole('menuitem', { name: 'Delete', exact: true }).click()
  await page.getByRole('button', { name: 'Delete object' }).click()
  await expect(actions).toHaveCount(0)
  await page.getByRole('tab', { name: 'Trash' }).click()
  const original = page.locator(`[aria-label="Restore version: ${newer}"]`)
  await expect(original).toHaveCount(1)
  const prefixURL = page.url()
  const marker = (await history()).current_version_id
  const release = Promise.withResolvers<void>()
  async function holdPrefix(route: Route) {
    if (new URL(route.request().url()).searchParams.has('prefix')) await release.promise
    await route.continue()
  }
  await page.route(`**${endpoint}/deleted?*`, holdPrefix)
  const other = await context.newPage()
  try {
    await other.route('**/api/v1/events', (route) => route.fulfill({ status: 204 }))
    await other.goto(prefixURL)
    await other.getByRole('button', { name: `Actions for ${key}` }).click()
    await other.getByRole('menuitem', { name: 'Versions', exact: true }).click()
    await other.getByRole('button', { name: `Actions for ${newer}` }).click()
    await other.getByRole('menuitem', { name: 'Permanently delete', exact: true }).click()
    await other.getByRole('button', { name: 'Permanently delete', exact: true }).click()
    await expect(other.getByText('Version permanently deleted', { exact: true })).toBeVisible()
    await other.getByRole('dialog', { name: 'Object versions' }).getByRole('button', { name: 'Close' }).click()
    await expect(other.locator(`[aria-label="Restore version: ${older}"]`)).toHaveCount(1)
    await other.route(`**${endpoint}/deleted?*`, holdPrefix)
    expect((await history()).current_version_id).toBe(marker)
    await page.getByRole('button', { name: bucket, exact: true }).click()
    await expect(page.locator(`[aria-label="Restore version: ${older}"]`)).toHaveCount(1)
    await page.goBack()
    await expect(page).toHaveURL(prefixURL)
    await actions.click()
    await page.getByRole('menuitem', { name: 'Restore', exact: true }).click()
    const review = page.getByRole('dialog', { name: 'Restore object' })
    await expect(review.locator(`[aria-label="Restore version: ${older}"]`)).toHaveCount(1)
    await expect(review.getByText('5 B', { exact: true })).toBeVisible()
    const response = page.waitForResponse(`**${endpoint}/restore`)
    await review.getByRole('button', { name: 'Restore', exact: true }).click()
    expect(await (await response).json()).toMatchObject({ key, restored_version_id: older })
    expect((await history()).current_version_id).toBe(older)

    await other.getByRole('button', { name: bucket, exact: true }).click()
    await expect(other.getByText('Trash is empty', { exact: true })).toBeVisible()
    await other.goBack()
    await expect(other).toHaveURL(prefixURL)
    await expect(other.getByRole('button', { name: bucket, exact: true })).toBeVisible()
    await expect(other.getByRole('button', { name: `Actions for ${key}` })).toHaveCount(0)
  } finally {
    release.resolve()
    await other.close()
  }
})
