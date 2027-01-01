import { expect, signIn, test } from './fixtures'

test('keyboard theme selection returns focus, persists and follows system changes', async ({ page, systemServer }) => {
  await page.emulateMedia({ colorScheme: 'light' })
  await signIn(page, systemServer.adminURL)
  const html = page.locator('html')
  const trigger = page.getByRole('button', { name: /^Theme:/ })
  await expect(trigger).toHaveAccessibleName('Theme: System')
  await trigger.press('Enter')
  await page.getByRole('menuitemradio', { name: 'Dark' }).press('Space')
  await expect(page.getByRole('menu')).toHaveCount(0)
  await expect(trigger).toBeFocused()
  await expect(html).toHaveClass(/dark/)
  await page.reload()
  await expect(trigger).toHaveAccessibleName('Theme: Dark')
  await expect(html).toHaveClass(/dark/)
  await trigger.click()
  await page.getByRole('menuitemradio', { name: 'System' }).click()
  await expect(html).not.toHaveClass(/dark/)
  await page.emulateMedia({ colorScheme: 'dark' })
  await expect(html).toHaveClass(/dark/)
  await trigger.click()
  await page.getByRole('menuitemradio', { name: 'Light' }).click()
  await expect(html).not.toHaveClass(/dark/)
})

test('theme variables recolor the live dashboard without resetting a form or adding history', async ({
  page,
  systemServer,
}) => {
  await signIn(page, systemServer.adminURL)
  await page.getByRole('link', { name: 'Buckets', exact: true }).click()
  await page.getByRole('button', { name: 'Create bucket' }).first().click()
  const dialog = page.getByRole('dialog', { name: 'Create bucket' })
  const field = dialog.getByLabel('Bucket name')
  await field.fill('draft-bucket')
  await page.evaluate(() => {
    const { style } = document.documentElement
    style.setProperty('--primary', 'rgb(20, 63, 144)')
    style.setProperty('--popover', 'rgb(252, 251, 247)')
    style.setProperty('--sidebar', 'rgb(220, 229, 247)')
  })
  await expect(dialog).toHaveCSS('background-color', 'rgb(252, 251, 247)')
  await expect(dialog.getByRole('button', { name: 'Create', exact: true })).toHaveCSS(
    'background-color',
    'rgb(20, 63, 144)'
  )
  await expect(page.locator('[data-slot="sidebar-inner"]')).toHaveCSS('background-color', 'rgb(220, 229, 247)')
  await expect(field).toHaveValue('draft-bucket')
  await page.keyboard.press('Escape')
  const overview = page.getByRole('link', { name: 'Overview', exact: true })
  await overview.click()
  await expect(page.getByRole('heading', { name: 'Overview', exact: true })).toBeVisible()
  await overview.click()
  await page.goBack()
  await expect(page.getByRole('heading', { name: 'Buckets', exact: true })).toBeVisible()
})
