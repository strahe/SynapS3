import { expect, signIn, test } from './fixtures'

test('the index file opens the overview and preserves the query', async ({ page, systemServer }) => {
  await signIn(page, systemServer.adminURL)
  await page.goto(new URL('/index.html?view=recent', systemServer.adminURL).href)
  await expect(page).toHaveURL(new URL('/?view=recent', systemServer.adminURL).href)
  await expect(page.getByRole('heading', { name: 'Overview', exact: true })).toBeVisible()
})

for (const [chunk, path, message, heading] of [
  ['Dashboard', '/', 'Could not load the dashboard.', 'Overview'],
  ['SettingsPage', '/settings', 'Could not load the page.', 'Settings'],
  ['TopologyCanvas', '/storage-topology', 'Could not load storage topology', 'Storage'],
] as const) {
  test(`a missing ${chunk} module leaves the user in control of reloading`, async ({ page, systemServer }) => {
    await signIn(page, systemServer.adminURL)
    let documents = 0
    let writes = 0
    page.on('request', (request) => {
      if (request.resourceType() === 'document') documents++
      if (request.method() !== 'GET') writes++
    })
    const moduleURL = `**/assets/${chunk}-*.js`
    await page.route(moduleURL, (route) => route.fulfill({ status: 404 }))
    const url = new URL(path, systemServer.adminURL).href
    await page.goto(url)
    const error = page.getByRole('alert').filter({ hasText: message })
    await expect(error).toContainText('Reloading this page may discard unsaved changes.')
    expect(documents).toBe(1)
    await page.unroute(moduleURL)
    await Promise.all([page.waitForEvent('load'), error.getByRole('button', { name: 'Reload page' }).click()])
    await expect(page.getByRole('heading', { name: heading, exact: true })).toBeVisible()
    if (chunk === 'TopologyCanvas') {
      await expect(page.getByLabel('Storage topology').or(page.getByText('No topology', { exact: true }))).toBeVisible()
    }
    await expect(error).toHaveCount(0)
    await expect(page).toHaveURL(url)
    expect(documents).toBe(2)
    expect(writes).toBe(0)
  })
}
