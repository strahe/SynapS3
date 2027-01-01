import type { Page, Route } from '@playwright/test'
import type { BucketDetail, ReplacementProviderCandidate } from '../src/api/client'
import { createOwnedBucket, expect, test } from './fixtures'

const endpoint = '**/api/v1/observability/providers/707/upload-speed-test'

async function reviewProvider(page: Page, adminURL: string) {
  const name = 'speed-review'
  await page.route('**/api/v1/events', (route) => route.fulfill({ status: 204 }))
  await createOwnedBucket(page, adminURL, name)
  await expect
    .poll(async () => {
      const response = await page.request.get(new URL(`/api/v1/buckets/${name}`, page.url()).href)
      const bucket: BucketDetail = await response.json()
      return bucket.data_sets.some((item) => item.is_current && item.copy_index === 0 && item.status === 'ready')
    })
    .toBe(true)
  await page.reload()
  const providers: ReplacementProviderCandidate[] = ['707', '808'].map((id) => ({
    provider_id: id,
    manual_selectable: true,
    approved_fresh: true,
    previously_used: false,
    upload_speed_testable: true,
  }))
  await page.route('**/replacement/providers', (route) => route.fulfill({ json: { providers } }))
  const review = page.getByRole('alertdialog', { name: 'Replace provider' })
  const testSpeed = review.getByRole('button', { name: /upload speed/i })
  async function openReview() {
    await page.getByRole('tab', { name: 'Storage', exact: true }).click()
    await page.getByRole('button', { name: 'Actions for Replica 1' }).click()
    await page.getByRole('menuitem', { name: 'Replace provider' }).click()
    await review.getByRole('combobox', { name: 'New provider' }).click()
    await page.getByRole('option', { name: 'Choose a provider' }).click()
  }
  async function inspect(id: string) {
    await review.getByRole('combobox', { name: 'Provider to review' }).click()
    await page.getByRole('button', { name: new RegExp(`^Registry ${id}\\b`) }).click()
  }

  await openReview()
  await inspect('707')
  return { review, testSpeed, openReview, inspect, providers }
}

test('a speed test stays with its provider when the replacement review is reopened', async ({ page, systemServer }) => {
  const { review, testSpeed, openReview, inspect } = await reviewProvider(page, systemServer.adminURL)
  const pending = Promise.withResolvers<Route>()
  let starts = 0
  await page.route(endpoint, (route) => {
    starts++
    pending.resolve(route)
  })
  await testSpeed.click()
  const request = await pending.promise
  await expect(testSpeed).toBeDisabled()
  await review.getByRole('button', { name: 'Cancel' }).click()
  await expect(review).toBeHidden()
  await page.getByRole('tab', { name: 'Settings', exact: true }).click()
  await openReview()
  await inspect('808')
  await expect(testSpeed).toBeEnabled()
  await inspect('707')
  await expect(testSpeed).toBeDisabled()
  await testSpeed.click({ force: true })
  await request.fulfill({ status: 409, json: {} })
  await expect(page.getByText(/Registry 707 is not available for testing/)).toBeVisible()
  await expect(testSpeed).toBeEnabled()
  expect(starts).toBe(1)
})

test('the candidate distinguishes a conflict from a failure and locks accepted retries during refresh', async ({
  page,
  systemServer,
}) => {
  const { review, testSpeed, inspect, providers } = await reviewProvider(page, systemServer.adminURL)
  const list = Promise.withResolvers<Route>()
  await page.route('**/replacement/providers', (route) => list.resolve(route))
  let starts = 0
  await page.route(endpoint, (route) => {
    if (++starts === 1) return route.fulfill({ status: 409, json: {} })
    if (starts === 2) return route.fulfill({ status: 503, json: {} })
    return route.fulfill({ status: 202, json: { task_id: 901, state: 'testing' } })
  })
  await testSpeed.click()
  await expect(review.getByText(/Registry 707 is not available for testing/)).toBeVisible()
  await expect(page.getByText('Upload speed test not started')).toHaveCount(0)
  await testSpeed.click()
  await expect(review.getByText(/Could not start the upload speed test for Registry 707/)).toBeVisible()
  await expect(review.getByText(/not available for testing/)).toHaveCount(0)
  await testSpeed.click()
  const read = await list.promise
  await inspect('808')
  await expect(testSpeed).toBeEnabled()
  await inspect('707')
  await expect(testSpeed).toBeDisabled()
  await testSpeed.click({ force: true })
  const candidate = providers.find((item) => item.provider_id === '707')
  if (!candidate) throw new Error('Missing candidate')
  candidate.upload_speed_testable = false
  candidate.upload_speed_test = { state: 'testing', bytes_per_second: 8 << 20, sample_bytes: 32 << 20 }
  await read.fulfill({ json: { providers } })
  await expect(review.getByText('Upload speed: Testing · last 8.0 MiB/s')).toBeVisible()
  await expect(testSpeed).toBeDisabled()
  expect(starts).toBe(3)
})
