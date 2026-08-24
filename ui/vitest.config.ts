/**
 * Test configuration, kept separate from `vite.config.ts`.
 *
 * Vitest ships its own copy of Vite's types, and importing `defineConfig` from
 * `vitest/config` into the build config makes the React plugin's type stop
 * matching — a build break for no benefit. Extending the app config here keeps
 * one source of truth for the `@schemas` alias while leaving the build alone.
 */

import { mergeConfig } from 'vite'
import { defineConfig } from 'vitest/config'

import viteConfig from './vite.config'

export default mergeConfig(
  viteConfig,
  defineConfig({
    test: {
      // The state modules are pure; component tests need a DOM.
      environment: 'jsdom',
      include: ['src/**/*.test.ts', 'src/**/*.test.tsx'],
    },
  }),
)
