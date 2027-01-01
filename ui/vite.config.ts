import { fileURLToPath, URL } from 'node:url'
import { svelte } from '@sveltejs/vite-plugin-svelte'
import tailwindcss from '@tailwindcss/vite'
import { defineConfig } from 'vitest/config'

const admin = process.env.SYNAPS3_ADMIN_URL ?? 'http://localhost:9090'

export default defineConfig({
  plugins: [svelte(), tailwindcss()],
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
