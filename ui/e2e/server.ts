import { type ChildProcess, spawn } from 'node:child_process'
import { readFileSync } from 'node:fs'
import path from 'node:path'

const root = path.resolve(import.meta.dirname, '../..')
const serverBinary = path.join(root, 'bin/synaps3-systemtest')
const dist = path.join(root, 'ui/dist')
const processTimeout = 10_000

async function verifyAssets(adminURL: string) {
  const index = readFileSync(path.join(dist, 'index.html'), 'utf8')
  const script = index.match(/<script\b[^>]*\bsrc="(\/[^"]+)"/)?.[1]
  if (!script) throw new Error(`No entry script in ${dist}/index.html`)
  for (const file of ['/', script]) {
    const response = await fetch(new URL(file, adminURL), { signal: AbortSignal.timeout(processTimeout) })
    const expected = readFileSync(path.join(dist, file === '/' ? 'index.html' : file))
    if (!response.ok || !expected.equals(new Uint8Array(await response.arrayBuffer()))) {
      throw new Error(`Unexpected embedded dashboard at ${file}, expected assets from ${dist}`)
    }
  }
}

async function waitForExit(child: ChildProcess, timeout: number) {
  if (child.exitCode !== null || child.signalCode !== null) return child.exitCode
  return await new Promise<number | null>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`systemtest server did not exit within ${timeout}ms`)), timeout)
    child.once('exit', (code) => {
      clearTimeout(timer)
      resolve(code)
    })
  })
}

export async function stopProcess(child: ChildProcess, timeout = processTimeout) {
  if (child.exitCode !== null || child.signalCode !== null) return { exitCode: child.exitCode, forced: false }
  child.kill('SIGTERM')
  try {
    return { exitCode: await waitForExit(child, timeout), forced: false }
  } catch {
    if (child.exitCode === null) child.kill('SIGKILL')
    try {
      return { exitCode: await waitForExit(child, timeout), forced: true }
    } catch (killError) {
      throw new Error('systemtest server did not exit after SIGKILL', { cause: killError })
    }
  }
}

export async function startServer(commitMaxWait: string) {
  if (!process.env.SYNAPS3_POSTGRES_TEST_DSN?.trim()) {
    throw new Error('Set SYNAPS3_POSTGRES_TEST_DSN to a PostgreSQL test database before running Playwright')
  }
  const child = spawn(serverBinary, ['--commit-max-wait', commitMaxWait], { stdio: ['ignore', 'pipe', 'pipe'] })
  child.stderr.on('data', (chunk) => {
    process.stderr.write(chunk)
  })
  try {
    const line = await new Promise<string>((resolve, reject) => {
      let stdout = ''
      const timer = setTimeout(
        () => reject(new Error('systemtest server did not publish its endpoint')),
        processTimeout
      )
      const fail = (error: Error) => {
        clearTimeout(timer)
        reject(error)
      }
      child.once('error', fail)
      child.once('exit', (code) => fail(new Error(`systemtest server exited with code ${code}`)))
      child.stdout.on('data', (chunk) => {
        stdout += chunk.toString()
        const newline = stdout.indexOf('\n')
        if (newline < 0) return
        clearTimeout(timer)
        resolve(stdout.slice(0, newline))
      })
    })
    const endpoint = JSON.parse(line) as { admin_url?: unknown }
    if (typeof endpoint.admin_url !== 'string' || !endpoint.admin_url.startsWith('http://127.0.0.1:')) {
      throw new Error(`systemtest server returned an invalid endpoint: ${line}`)
    }
    await verifyAssets(endpoint.admin_url)
    return { adminURL: endpoint.admin_url, process: child }
  } catch (error) {
    try {
      await stopProcess(child)
    } catch (cleanupError) {
      throw new AggregateError([error, cleanupError], 'Could not start or clean up the systemtest server', {
        cause: cleanupError,
      })
    }
    throw error
  }
}
