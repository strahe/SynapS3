import { expect, startServer, stopProcess, test } from './fixtures'

test('worker concurrency settings are saved and read back', async ({ page }) => {
  const settingsServer = await startServer('1s')
  try {
    await page.goto(settingsServer.adminURL)
    await page.getByLabel('Username').fill('admin')
    await page.getByLabel('Password').fill('system-test-admin-password')
    await page.getByRole('button', { name: 'Sign in' }).click()
    await page.getByRole('link', { name: 'Settings', exact: true }).click()
    await page.getByRole('tab', { name: 'Workers', exact: true }).click()
    const uploadConcurrency = page
      .getByRole('group')
      .filter({ has: page.getByText('Upload concurrency', { exact: true }) })
      .getByRole('spinbutton')
    const taskConcurrency = page
      .getByRole('group')
      .filter({ has: page.getByText('Task concurrency', { exact: true }) })
      .getByRole('spinbutton')
    await expect(uploadConcurrency).toHaveValue('4')
    await expect(taskConcurrency).toHaveValue('4')
    await expect(page.getByText('Storage mutation concurrency', { exact: true })).toHaveCount(0)
    await expect(page.getByText('Removal concurrency', { exact: true })).toHaveCount(0)
    await uploadConcurrency.fill('6')
    await page.getByRole('button', { name: 'Save', exact: true }).click()
    const settingsReview = page.getByRole('alertdialog', { name: 'Save reviewed settings' })
    await expect(settingsReview.getByText('Upload concurrency', { exact: true })).toBeVisible()
    await expect(settingsReview.getByText('Increases concurrent uploads.', { exact: true })).toBeVisible()
    const savedSettings = page.waitForResponse(
      (response) => response.url().endsWith('/api/v1/settings') && response.request().method() === 'PUT'
    )
    await settingsReview.getByRole('button', { name: 'Save settings', exact: true }).click()
    expect((await savedSettings).status()).toBe(200)
    await expect(settingsReview).toBeHidden()
    await expect(page.getByText('Settings were saved. Restart SynapS3 to apply runtime changes.')).toBeVisible()
    await page.reload()
    await page.getByRole('tab', { name: 'Workers', exact: true }).click()
    await expect(uploadConcurrency).toHaveValue('6')
    await expect(taskConcurrency).toHaveValue('4')
  } finally {
    await page.context().close()
    expect(await stopProcess(settingsServer.process, 10_000)).toEqual({ exitCode: 0, forced: false })
  }
})

test('S3 stall timeout settings are saved and read back', async ({ page }) => {
  const settingsServer = await startServer('1s')
  try {
    await page.goto(settingsServer.adminURL)
    await page.getByLabel('Username').fill('admin')
    await page.getByLabel('Password').fill('system-test-admin-password')
    await page.getByRole('button', { name: 'Sign in' }).click()
    await page.getByRole('link', { name: 'Settings', exact: true }).click()
    const readTimeout = page
      .getByRole('group')
      .filter({ has: page.getByText('Read stall timeout', { exact: true }) })
      .getByRole('textbox')
    const writeTimeout = page
      .getByRole('group')
      .filter({ has: page.getByText('Write stall timeout', { exact: true }) })
      .getByRole('textbox')
    await expect(readTimeout).toHaveValue('1m0s')
    await expect(writeTimeout).toHaveValue('1m0s')
    await readTimeout.fill('30s')
    await writeTimeout.fill('2m0s')
    const savedSettings = page.waitForResponse(
      (response) => response.url().endsWith('/api/v1/settings') && response.request().method() === 'PUT'
    )
    await page.getByRole('button', { name: 'Save', exact: true }).click()
    expect((await savedSettings).status()).toBe(200)
    await expect(page.getByText('Settings were saved. Restart SynapS3 to apply runtime changes.')).toBeVisible()
    await page.reload()
    await expect(readTimeout).toHaveValue('30s')
    await expect(writeTimeout).toHaveValue('2m0s')
  } finally {
    await page.context().close()
    expect(await stopProcess(settingsServer.process, 10_000)).toEqual({ exitCode: 0, forced: false })
  }
})

test('per-user bucket limit is reviewed, saved and read back', async ({ page }) => {
  const settingsServer = await startServer('1s')
  try {
    await page.goto(settingsServer.adminURL)
    await page.getByLabel('Username').fill('admin')
    await page.getByLabel('Password').fill('system-test-admin-password')
    await page.getByRole('button', { name: 'Sign in' }).click()
    await page.getByRole('link', { name: 'Settings', exact: true }).click()
    const bucketLimit = page
      .getByRole('group')
      .filter({ has: page.getByText('Max buckets per user', { exact: true }) })
      .getByRole('spinbutton')
    await expect(bucketLimit).toHaveValue('10')
    await bucketLimit.fill('20')
    await page.getByRole('button', { name: 'Save', exact: true }).click()
    const settingsReview = page.getByRole('alertdialog', { name: 'Save reviewed settings' })
    await expect(
      settingsReview.getByText('Lets each User+ S3 user create more buckets, which spend wallet funds.', {
        exact: true,
      })
    ).toBeVisible()
    const savedSettings = page.waitForResponse(
      (response) => response.url().endsWith('/api/v1/settings') && response.request().method() === 'PUT'
    )
    await settingsReview.getByRole('button', { name: 'Save settings', exact: true }).click()
    expect((await savedSettings).status()).toBe(200)
    await page.reload()
    await expect(bucketLimit).toHaveValue('20')
  } finally {
    await page.context().close()
    expect(await stopProcess(settingsServer.process, 10_000)).toEqual({ exitCode: 0, forced: false })
  }
})
