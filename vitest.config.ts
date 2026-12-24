import { configDefaults, defineConfig } from 'vitest/config';
import { fileURLToPath } from 'node:url';

export default defineConfig({
  test: {
    testTimeout: 15000,
    exclude: [...configDefaults.exclude, '.worktrees/**'],
    // Integration tests run against a throwaway LOCAL mosquitto (started by this globalSetup and
    // injected below), never the production broker — so a crashed run can't leak ghost state.
    globalSetup: ['./test/helpers/global-broker.ts'],
    env: {
      // A clone without a .env has no machine name; test daemons name their own machines anyway.
      CORAL_MACHINE: 'vitest',
      CORAL_BROKER_URL: 'mqtt://127.0.0.1:18830',
      CORAL_BROKER_USER: '',
      CORAL_BROKER_PASS: '',
    },
    // The `@oh-my-pi/pi-tui` subpaths the coral omp hook imports only resolve inside the omp
    // runtime; map them to stubs so tests that import the hook can resolve them.
    alias: {
      '@oh-my-pi/pi-tui/text/width': fileURLToPath(new URL('./test/stubs/pi-tui-width.ts', import.meta.url)),
      '@oh-my-pi/pi-tui/host': fileURLToPath(new URL('./test/stubs/pi-tui-host.ts', import.meta.url)),
      '@oh-my-pi/pi-tui/element': fileURLToPath(new URL('./test/stubs/pi-tui-element.ts', import.meta.url)),
    },
  },
});
