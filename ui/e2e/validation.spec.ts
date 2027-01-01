import { expect, signIn, test } from './fixtures'

test('bucket and upload errors explain the name rules and UTF-8 key limit', async ({ page, systemServer }) => {
  await signIn(page, systemServer.adminURL)
  await page.getByRole('link', { name: 'Buckets', exact: true }).click()
  await page.getByRole('button', { name: 'Create bucket' }).first().click()
  const dialog = page.getByRole('dialog', { name: 'Create bucket' })
  await dialog.getByLabel('Owner').click()
  await page.getByRole('option', { name: 'SYSTEMTESTOWNER (User+)' }).click()
  const create = dialog.getByRole('button', { name: 'Create', exact: true })
  for (const name of ['ab', 'ABC']) {
    await dialog.getByLabel('Bucket name').fill(name)
    const rejected = page.waitForResponse(
      (response) => response.url().endsWith('/api/v1/buckets') && response.request().method() === 'POST'
    )
    await create.click()
    expect((await rejected).status()).toBe(400)
    await expect(dialog.getByText(/3 to 63 lowercase letters, digits or hyphens/)).toBeVisible()
  }
  const bucket = 'name-validation-e2e'
  await dialog.getByLabel('Bucket name').fill(bucket)
  await create.click()
  await expect(page.getByRole('heading', { name: bucket })).toBeVisible()
  const folder = new URL(`/buckets/${bucket}`, systemServer.adminURL)
  folder.searchParams.set('prefix', `${'文'.repeat(340)}/`)
  await page.goto(folder.href)
  await page.getByRole('button', { name: 'Upload files', exact: true }).first().click()
  const upload = page.getByRole('dialog', { name: 'Upload files' })
  await upload.getByLabel('Files').setInputFiles({ name: 'file.txt', mimeType: 'text/plain', buffer: Buffer.from('x') })
  const rejected = page.waitForResponse('**/objects/upload?*')
  await upload.getByRole('button', { name: 'Upload', exact: true }).click()
  expect((await rejected).status()).toBe(400)
  const detail = /Shorten the folder path or file name.*1024 UTF-8 bytes/
  await upload.getByRole('note', { name: detail }).hover()
  await expect(page.getByRole('tooltip')).toContainText(detail)
  await expect(upload.getByRole('button', { name: 'Retry failed' })).toHaveCount(0)
  await expect(upload.getByText(/retrying it may create a new version/i)).toHaveCount(0)
})

test('the settings summary and both inputs identify their concurrency errors', async ({ page, systemServer }) => {
  await signIn(page, systemServer.adminURL)
  await page.getByRole('link', { name: 'Settings', exact: true }).click()
  const fields = [
    ['Filecoin', 'Observability concurrency'],
    ['Workers', 'Task concurrency'],
  ] as const
  for (const [tab, name] of fields) {
    await page.getByRole('tab', { name: new RegExp(`^${tab}`) }).click()
    const input = page.getByRole('spinbutton', { name, exact: true })
    await input.fill('0')
    await expect(input).toHaveAccessibleDescription('must be >= 1, got 0')
  }
  await page.getByRole('tab', { name: 'S3 API' }).click()
  await page.getByRole('textbox', { name: 'Region', exact: true }).fill('review-region')
  await page.getByRole('button', { name: 'Save', exact: true }).click()
  const review = page.getByRole('alertdialog', { name: 'Save reviewed settings' })
  await review.getByRole('button', { name: 'Save settings', exact: true }).click()
  const summary = review.getByRole('alert')
  for (const [, name] of fields) {
    await expect(summary).toContainText(`${name}: must be >= 1, got 0`)
  }
  await expect(summary).not.toContainText(/filecoin\.observability|worker\.tasks/)
})
