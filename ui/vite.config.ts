import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import { fileURLToPath, URL } from 'node:url'

const repositoryRoot = fileURLToPath(new URL('..', import.meta.url))

// The schema and the shipped examples live outside ui/ on purpose: both sides
// of the contract validate against the same files (see schemas/README.md), so
// the UI imports them rather than keeping a copy that could drift.
export default defineConfig({
  plugins: [react()],
  resolve: {
    alias: {
      '@schemas': fileURLToPath(new URL('../schemas', import.meta.url)),
      '@examples': fileURLToPath(new URL('../examples', import.meta.url)),
    },
  },
  server: {
    port: 5173,
    fs: { allow: [repositoryRoot] },
    proxy: {
      // The control-plane API (services/api) serves /v1; proxying keeps the
      // browser same-origin, so no CORS configuration is needed in development.
      // ARTIO_ETL_API moves it, as the platform demo does when 8000 is taken.
      '/v1': { target: process.env.ARTIO_ETL_API ?? 'http://127.0.0.1:8000', changeOrigin: true },
    },
  },
})
