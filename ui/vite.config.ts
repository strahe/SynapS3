import { mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { dirname, join, relative } from 'node:path'
import { fileURLToPath, URL } from 'node:url'
import { gzipSync } from 'node:zlib'
import { svelte } from '@sveltejs/vite-plugin-svelte'
import tailwindcss from '@tailwindcss/vite'
import { defineConfig } from 'vitest/config'

const admin = process.env.SYNAPS3_ADMIN_URL ?? 'http://localhost:9090'

function writeEmbeddedAssets(dir: string) {
  const output = join(dir, '.embed')
  rmSync(output, { recursive: true, force: true })
  for (const file of readdirSync(dir, { recursive: true, withFileTypes: true })) {
    if (!file.isFile()) continue
    const source = join(file.parentPath, file.name)
    const target = join(output, relative(dir, source))
    const original = readFileSync(source)
    const compressed = /\.(js|css)$/.test(file.name) ? gzipSync(original, { level: 9 }) : null
    mkdirSync(dirname(target), { recursive: true })
    if (compressed && compressed.length < original.length) writeFileSync(target + '.gz', compressed)
    else writeFileSync(target, original)
  }
}

export default defineConfig({
  plugins: [
    svelte(),
    tailwindcss(),
    {
      name: 'embed-dashboard',
      apply: 'build',
      writeBundle({ dir }) {
        if (dir) writeEmbeddedAssets(dir)
      },
    },
  ],
  resolve: {
    alias: {
      '@': fileURLToPath(new URL('./src', import.meta.url)),
      $lib: fileURLToPath(new URL('./src/lib', import.meta.url)),
    },
  },
  server: {
    proxy: { '/api': admin, '/healthz': admin, '/metrics': admin },
  },
  test: { include: ['test/**/*.test.ts'] },
})
