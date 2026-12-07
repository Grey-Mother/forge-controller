import { defineConfig } from 'vitest/config';

/**
 * One config, three projects (run a single suite with `vitest run --project <name>`):
 *  - unit:        fast, isolated; parallel. `pnpm unit-tests`.
 *  - integration: talks to real Kafka from `pnpm devstack`; serial (containers/brokers shouldn't
 *                 contend). `pnpm integration-tests`.
 *  - system:      hits a running server via tests/utils/api. `pnpm system-tests`.
 *
 * Split by directory, matching the existing tests/ layout — no files move. env.ts requires every var,
 * so unit tests mock modules that import it rather than relying on a .env being present.
 */
const shared = { globals: true } as const;

export default defineConfig({
  test: {
    projects: [
      {
        test: { ...shared, name: 'unit', include: ['tests/unit/**/*.test.ts'] },
      },
      {
        test: {
          ...shared,
          name: 'integration',
          include: ['tests/integration/**/*.test.ts'],
          pool: 'forks',
          fileParallelism: false,
          maxWorkers: 1,
          testTimeout: 30_000,
          hookTimeout: 30_000,
        },
      },
      {
        test: { ...shared, name: 'system', include: ['tests/system/**/*.test.ts'] },
      },
    ],
  },
});
