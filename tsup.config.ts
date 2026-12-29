import { defineConfig } from 'tsup'

export default defineConfig({
  entry: { index: 'src/index.ts', workflow: 'src/workflow.ts' },
  format: ['esm', 'cjs'],
  dts: true,
  clean: true,
  sourcemap: true,
  splitting: false,
  external: [/^@temporalio\//, '@pushary/server', /^@pushary\/server\//],
})
