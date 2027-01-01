import { test as base, expect, type Page, type Route } from '@playwright/test'
import type { FilecoinReadinessData, UploadSpeedSummary } from '../src/api/client'
import { startServer, stopProcess } from './server'

export async function mockReadyDashboard(page: Page) {
  const readiness: FilecoinReadinessData = {
    status: 'ready',
    mode: 'runtime',
    checked_at: '2026-10-10T00:00:00Z',
    checks: [],
  }
  const speeds: UploadSpeedSummary = {
    auto_scope: 'trusted',
    trusted: { total: 2, succeeded: 2, failed: 0, testing: 0, untested: 0 },
    other: { total: 0, succeeded: 0, failed: 0, testing: 0, untested: 0 },
    selectable_providers: 2,
    required_copies: 2,
    ready: true,
    can_provision_default: true,
    can_test_remaining: false,
  }
  await page.route('**/api/v1/filecoin/readiness', (route) => route.fulfill({ json: readiness }))
  await page.route('**/api/v1/observability/providers/upload-speed-summary', (route) => route.fulfill({ json: speeds }))
}

export async function signIn(page: Page, adminURL: string, heading = 'Overview') {
  await page.goto(adminURL)
  await page.getByLabel('Username').fill('admin')
  await page.getByLabel('Password').fill('system-test-admin-password')
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(page.getByRole('heading', { name: heading, exact: true })).toBeVisible()
}

export async function createOwnedBucket(page: Page, adminURL: string, name: string) {
  await signIn(page, adminURL)
  await page.getByRole('link', { name: 'Buckets', exact: true }).click()
  await page.getByRole('button', { name: 'Create bucket' }).first().click()
  const create = page.getByRole('dialog', { name: 'Create bucket' })
  await create.getByLabel('Bucket name').fill(name)
  await create.getByLabel('Owner').click()
  await page.getByRole('option', { name: 'SYSTEMTESTOWNER (User+)' }).click()
  await create.getByRole('button', { name: 'Create', exact: true }).click()
  await expect(page.getByRole('heading', { name })).toBeVisible()
}

export async function holdAdminEvent(page: Page) {
  let stream: Route | undefined
  await page.route('**/api/v1/events', (route) => {
    if (stream) return route.fulfill({ status: 204 })
    stream = route
  })
  return async (event: { topic: string; [key: string]: unknown }) => {
    await expect.poll(() => !!stream).toBe(true)
    await stream?.fulfill({
      contentType: 'text/event-stream',
      body: `event: ${event.topic}\ndata: ${JSON.stringify(event)}\n\n`,
    })
  }
}

export const test = base.extend<{ systemServer: { adminURL: string }; commitMaxWait: string }>({
  commitMaxWait: ['1s', { option: true }],
  systemServer: [
    async ({ commitMaxWait }, use) => {
      const server = await startServer(commitMaxWait)
      try {
        await use(server)
      } finally {
        expect(await stopProcess(server.process)).toEqual({ exitCode: 0, forced: false })
      }
    },
    { auto: true },
  ],
  page: async ({ page }, use, testInfo) => {
    const diagnostics: string[] = []
    page.on('console', (message) => diagnostics.push(`console ${message.type()}: ${message.text()}`))
    page.on('pageerror', (error) => diagnostics.push(`pageerror: ${error.message}`))
    page.on('requestfailed', (request) => {
      diagnostics.push(
        `requestfailed ${request.method()} ${new URL(request.url()).pathname}: ${request.failure()?.errorText}`
      )
    })
    page.on('response', (response) => {
      if (response.status() >= 400) {
        diagnostics.push(
          `response ${response.status()} ${response.request().method()} ${new URL(response.url()).pathname}`
        )
      }
    })
    await use(page)
    if (testInfo.status !== testInfo.expectedStatus && diagnostics.length > 0) {
      await testInfo.attach('browser-diagnostics', {
        body: Buffer.from(
          `${diagnostics.join('\n').replaceAll(/(\/api\/v1\/s3-users\/)\S+?(?=[/?\s:]|$)/g, '$1[redacted]')}\n`
        ),
        contentType: 'text/plain',
      })
    }
  },
})

export { expect }
